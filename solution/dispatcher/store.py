# Durable state in SQLite. Every decision is committed before the side effect it causes (the
# HTTP call), so after a crash the database always says what needs to be reconciled.
#
# `calls` holds one row per attempt slot, keyed by request_id = "<campaign>:<lead>:<attempt_no>".
# Call states:
#   dialing     decided to dial; the POST may or may not have been sent
#   active      accepted by the provider (counts as an attempt, R4)
#   ended       result received
#   not_placed  definitely not placed (503, or 404 on lookup after an ambiguous 504)
# `dialing` and `active` calls both hold a tenant slot and the phone number. Uncertain = busy.
from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from typing import Optional

from .rules import Candidate, Outcome, decide_after_call

SCHEMA = """
CREATE TABLE IF NOT EXISTS leads (
    campaign_id   TEXT NOT NULL,
    lead_id       TEXT NOT NULL,
    tenant_id     TEXT NOT NULL,
    phone         TEXT NOT NULL,
    max_attempts  INTEGER NOT NULL,
    state         TEXT NOT NULL DEFAULT 'pending'
                  CHECK (state IN ('pending','completed','exhausted','dnd_blocked')),
    kind          TEXT NOT NULL DEFAULT 'fresh' CHECK (kind IN ('fresh','retry','callback')),
    eligible_at   TEXT,              -- ISO time; NULL = now (fresh leads)
    PRIMARY KEY (campaign_id, lead_id)
);
CREATE INDEX IF NOT EXISTS leads_phone ON leads(phone);

CREATE TABLE IF NOT EXISTS calls (
    request_id    TEXT PRIMARY KEY,  -- deterministic: campaign:lead:attempt_no
    campaign_id   TEXT NOT NULL,
    lead_id       TEXT NOT NULL,
    tenant_id     TEXT NOT NULL,
    phone         TEXT NOT NULL,
    attempt_no    INTEGER NOT NULL,
    state         TEXT NOT NULL CHECK (state IN ('dialing','active','ended','not_placed')),
    call_sid      TEXT UNIQUE,
    created_at    TEXT,              -- provider sim time the call was accepted
    status        TEXT,
    disposition   TEXT,
    callback_at   TEXT,
    ended_at      TEXT,
    owner         TEXT,              -- dispatcher that is placing this call (see workers)
    UNIQUE (campaign_id, lead_id, attempt_no),
    FOREIGN KEY (campaign_id, lead_id) REFERENCES leads(campaign_id, lead_id)
);
CREATE INDEX IF NOT EXISTS calls_state ON calls(state);

CREATE TABLE IF NOT EXISTS workers (
    worker_id   TEXT PRIMARY KEY,   -- one per running dispatcher, e.g. "127.0.0.1:8200"
    heartbeat   REAL NOT NULL       -- wall-clock time of the last tick
);

CREATE TABLE IF NOT EXISTS dnd_phones (
    phone   TEXT PRIMARY KEY,
    at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS webhooks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    request_id  TEXT,
    call_sid    TEXT,
    body        TEXT NOT NULL,
    applied     INTEGER NOT NULL    -- 1 = changed state, 0 = duplicate / unknown
);
"""

IN_FLIGHT = ("dialing", "active")


def _ts(v: Optional[str]) -> Optional[datetime]:
    return datetime.fromisoformat(v) if v else None


def request_id_for(campaign_id: str, lead_id: str, attempt_no: int) -> str:
    # One stable id per attempt slot. The provider creates at most one call per request_id, so
    # retrying after a crash or 504 can never place the same attempt twice.
    return f"{campaign_id}:{lead_id}:{attempt_no}"


class Store:
    def __init__(self, path: str, retry_policy: dict):
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False, timeout=30)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript(SCHEMA)
        self.retry_policy = retry_policy

    @contextmanager
    def tx(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.db
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    # --- setup ---
    def load_leads(self, leads: list[dict]) -> None:
        # Idempotent: reloading the fixtures after a restart changes nothing.
        with self.tx() as db:
            db.executemany(
                "INSERT OR IGNORE INTO leads(campaign_id, lead_id, tenant_id, phone, max_attempts)"
                " VALUES (:campaign_id, :lead_id, :tenant_id, :phone, :max_attempts)", leads)

    # --- reads ---
    def attempts(self, campaign_id: str, lead_id: str) -> int:
        # R4: only calls accepted by the provider count as attempts.
        return self.db.execute(
            "SELECT COUNT(*) FROM calls WHERE campaign_id=? AND lead_id=? AND state IN ('active','ended')",
            (campaign_id, lead_id)).fetchone()[0]

    def in_flight_calls(self) -> list[sqlite3.Row]:
        return self.db.execute("SELECT * FROM calls WHERE state IN ('dialing','active')").fetchall()

    def dnd_phones(self) -> set[str]:
        return {r[0] for r in self.db.execute("SELECT phone FROM dnd_phones")}

    def candidates(self) -> list[Candidate]:
        rows = self.db.execute("""
            SELECT l.*, (SELECT COUNT(*) FROM calls c WHERE c.campaign_id=l.campaign_id
                         AND c.lead_id=l.lead_id AND c.state IN ('active','ended')) AS attempts
            FROM leads l
            WHERE l.state='pending' AND NOT EXISTS (
                SELECT 1 FROM calls c WHERE c.campaign_id=l.campaign_id AND c.lead_id=l.lead_id
                AND c.state IN ('dialing','active'))
        """).fetchall()
        return [Candidate(r["campaign_id"], r["lead_id"], r["tenant_id"], r["phone"], r["kind"],
                          _ts(r["eligible_at"]))
                for r in rows if r["attempts"] < r["max_attempts"]]

    def pending_count(self) -> int:
        return self.db.execute("SELECT COUNT(*) FROM leads WHERE state='pending'").fetchone()[0]

    def get_call(self, request_id: str) -> Optional[sqlite3.Row]:
        return self.db.execute("SELECT * FROM calls WHERE request_id=?", (request_id,)).fetchone()

    # --- writes ---
    def heartbeat(self, worker_id: str, now: float) -> None:
        with self.tx() as db:
            db.execute("INSERT INTO workers(worker_id, heartbeat) VALUES (?,?) "
                       "ON CONFLICT(worker_id) DO UPDATE SET heartbeat=excluded.heartbeat",
                       (worker_id, now))

    def live_workers(self, now: float, lease_s: float) -> set[str]:
        return {r[0] for r in self.db.execute(
            "SELECT worker_id FROM workers WHERE heartbeat >= ?", (now - lease_s,))}

    def begin_dial(self, c: Candidate, owner: str = "local",
                   tenant_cap: Optional[int] = None) -> Optional[str]:
        # Claims an attempt slot and records the intent to dial before anything is sent.
        # Every rule that depends on shared state is re-checked inside the write transaction,
        # so several dispatchers on one database can never over-commit a tenant or a phone.
        # Returns the request_id, or None if another dispatcher got there first.
        with self.tx() as db:
            lead = db.execute("SELECT state, max_attempts FROM leads WHERE campaign_id=? AND lead_id=?",
                              (c.campaign_id, c.lead_id)).fetchone()
            busy = db.execute(
                "SELECT 1 FROM calls WHERE state IN ('dialing','active') AND "
                "((campaign_id=? AND lead_id=?) OR phone=?) LIMIT 1",
                (c.campaign_id, c.lead_id, c.phone)).fetchone()
            dnd = db.execute("SELECT 1 FROM dnd_phones WHERE phone=?", (c.phone,)).fetchone()
            active = db.execute("SELECT COUNT(*) FROM calls WHERE tenant_id=? AND "
                                "state IN ('dialing','active')", (c.tenant_id,)).fetchone()[0]
            n = self.attempts(c.campaign_id, c.lead_id) + 1
            if (lead["state"] != "pending" or n > lead["max_attempts"] or busy or dnd
                    or (tenant_cap is not None and active >= tenant_cap)):
                return None
            rid = request_id_for(c.campaign_id, c.lead_id, n)
            # After a 503 the slot already exists as not_placed: reuse the same request_id.
            db.execute("""
                INSERT INTO calls(request_id, campaign_id, lead_id, tenant_id, phone, attempt_no,
                                  state, owner)
                VALUES (?,?,?,?,?,?,'dialing',?)
                ON CONFLICT(request_id) DO UPDATE SET state='dialing', owner=excluded.owner
                WHERE state='not_placed'
            """, (rid, c.campaign_id, c.lead_id, c.tenant_id, c.phone, n, owner))
            state = db.execute("SELECT state FROM calls WHERE request_id=?", (rid,)).fetchone()[0]
            if state != "dialing":  # Shouldn't happen, but never risk a re-dial
                raise RuntimeError(f"attempt slot {rid} is {state}, not dialable")
        return rid

    def mark_accepted(self, request_id: str, call_sid: str, created_at: Optional[str]) -> None:
        # Never moves a call backwards: the webhook may arrive before the 201.
        with self.tx() as db:
            db.execute("""UPDATE calls SET state='active', call_sid=?, created_at=?
                          WHERE request_id=? AND state IN ('dialing','not_placed')""",
                       (call_sid, created_at, request_id))

    def mark_not_placed(self, request_id: str) -> None:
        with self.tx() as db:
            db.execute("UPDATE calls SET state='not_placed' WHERE request_id=? AND state='dialing'",
                       (request_id,))

    def apply_result(self, result: dict) -> bool:
        # Applies a call result (webhook or poll) exactly once. Returns False for duplicates.
        with self.tx() as db:
            call = db.execute("SELECT * FROM calls WHERE request_id=?",
                              (result.get("request_id"),)).fetchone()
            if call is None and result.get("call_sid"):
                call = db.execute("SELECT * FROM calls WHERE call_sid=?",
                                  (result["call_sid"],)).fetchone()
            applied = call is not None and call["state"] != "ended"
            db.execute("INSERT INTO webhooks(request_id, call_sid, body, applied) VALUES (?,?,?,?)",
                       (result.get("request_id"), result.get("call_sid"),
                        json.dumps(result, sort_keys=True), int(applied)))
            if not applied:
                return False

            db.execute("""UPDATE calls SET state='ended', call_sid=?, created_at=COALESCE(created_at, ?),
                          status=?, disposition=?, callback_at=?, ended_at=? WHERE request_id=?""",
                       (result["call_sid"], result.get("started_at"), result["status"],
                        result.get("disposition"), result.get("callback_at"), result["ended_at"],
                        call["request_id"]))

            cid, lid, phone = call["campaign_id"], call["lead_id"], call["phone"]
            if result.get("disposition") == "dnd":
                db.execute("INSERT OR IGNORE INTO dnd_phones(phone, at) VALUES (?,?)",
                           (phone, result["ended_at"]))

            lead = db.execute("SELECT * FROM leads WHERE campaign_id=? AND lead_id=?",
                              (cid, lid)).fetchone()
            if lead["state"] == "pending":
                is_dnd = db.execute("SELECT 1 FROM dnd_phones WHERE phone=?", (phone,)).fetchone()
                out = decide_after_call(
                    result["status"], result.get("disposition"), _ts(result["ended_at"]),
                    _ts(result.get("callback_at")), self.attempts(cid, lid), lead["max_attempts"],
                    bool(is_dnd), self.retry_policy)
                self._set_lead(cid, lid, out)

            if result.get("disposition") == "dnd":
                self._block_other_leads(phone)
            return True

    def _set_lead(self, cid: str, lid: str, out: Outcome) -> None:
        self.db.execute("UPDATE leads SET state=?, kind=COALESCE(?, kind), eligible_at=? "
                        "WHERE campaign_id=? AND lead_id=?",
                        (out.state, out.kind, out.eligible_at.isoformat() if out.eligible_at else None,
                         cid, lid))

    def _block_other_leads(self, phone: str) -> None:
        # R8: other pending leads with this phone end now (exhausted takes precedence over
        # dnd_blocked). None can have a call in flight, since R3 kept the phone busy until now.
        for l in self.db.execute("SELECT * FROM leads WHERE phone=? AND state='pending'", (phone,)).fetchall():
            n = self.attempts(l["campaign_id"], l["lead_id"])
            state = "exhausted" if n >= l["max_attempts"] else "dnd_blocked"
            self._set_lead(l["campaign_id"], l["lead_id"], Outcome(state))

    # --- output ---
    def final_rows(self) -> list[dict]:
        out = []
        for l in self.db.execute("SELECT * FROM leads ORDER BY campaign_id, lead_id"):
            last = self.db.execute("""SELECT status, disposition FROM calls
                WHERE campaign_id=? AND lead_id=? AND state='ended'
                ORDER BY attempt_no DESC LIMIT 1""", (l["campaign_id"], l["lead_id"])).fetchone()
            out.append({"campaign_id": l["campaign_id"], "lead_id": l["lead_id"],
                        "final_state": l["state"],
                        "attempts": self.attempts(l["campaign_id"], l["lead_id"]),
                        "last_status": (last["status"] or "") if last else "",
                        "last_disposition": (last["disposition"] or "") if last else ""})
        return out
