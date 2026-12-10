# Dispatcher service: scheduler loop and webhook receiver on a single asyncio event loop, sharing
# one SQLite store. Store calls are short and synchronous, so they never interleave.
from __future__ import annotations

import asyncio
import csv
import hashlib
import hmac
import json
import logging
import os
import time
from datetime import datetime, timedelta
from typing import Optional

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .config import Config
from .provider import Provider, SimClock
from .rules import Candidate, select_dials
from .store import Store

log = logging.getLogger("dispatcher")

# The longest possible call is ~390 sim seconds (30s ringing + 360s talk). A call still active
# after POLL_AFTER has a late or lost webhook, so its result is polled instead.
POLL_AFTER = timedelta(minutes=7)
POLL_EVERY_REAL_S = 0.3
# Calls are only started while the window is open (R1). The decision is made inside the window;
# request latency is milliseconds, well within the provider's 120s clock-skew allowance. A larger
# margin would wrongly push callbacks due just before close to the next day.
END_MARGIN = timedelta(0)
TICK_REAL_S = 0.02
REJECT_HOLD_REAL_S = 1.0
# Several dispatchers can share one database. Each one heartbeats; a `dialing` call whose owner
# has missed heartbeats for LEASE_REAL_S is treated as abandoned and resolved by someone else.
HEARTBEAT_REAL_S = 0.25
LEASE_REAL_S = 2.0


def event(msg: str, **kw):
    log.info(json.dumps({"msg": msg, **kw}, default=str))


def verify_signature(secret: str, body: bytes, signature: Optional[str]) -> bool:
    if not signature:
        return False
    expected = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


class Dispatcher:
    def __init__(self, cfg: Config, store: Store, provider: Provider, callback_url: str, out_path: str,
                 worker_id: str = "local"):
        self.worker_id = worker_id
        self.last_heartbeat = 0.0
        self.cfg, self.store, self.provider = cfg, store, provider
        self.callback_url, self.out_path = callback_url, out_path
        self.clock: Optional[SimClock] = None
        self.tasks: dict[str, asyncio.Task] = {}      # request_id -> running dial/resolve task
        self.last_poll: dict[str, float] = {}         # request_id -> real time of last poll
        self.hold: dict[tuple, float] = {}            # (campaign, lead) -> real time, after a 4xx
        self.done = asyncio.Event()
        # Calls that were active when this process started. Their webhooks may have been sent
        # while we were down, so they are polled straight away instead of after POLL_AFTER.
        self.check_on_start: set[str] = set()

    # --- main loop ---
    async def run(self):
        self.clock = await self.provider.clock()
        self.check_on_start = {c["request_id"] for c in self.store.in_flight_calls()
                               if c["state"] == "active"}
        event("start", sim_now=self.clock.now().isoformat(), pending=self.store.pending_count())
        while True:
            now = self.clock.now()
            self.reconcile(now)
            if self.store.pending_count() == 0 and not self.store.in_flight_calls():
                break
            self.schedule(now)
            if time.time() - self.last_heartbeat > HEARTBEAT_REAL_S:
                self.last_heartbeat = time.time()
                self.store.heartbeat(self.worker_id, self.last_heartbeat)
            await asyncio.sleep(TICK_REAL_S)
        # Let in-flight lookups finish before writing the output.
        if self.tasks:
            await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.write_final_state()
        event("done", sim_now=self.clock.now().isoformat(), out=self.out_path)
        self.done.set()

    def schedule(self, now):
        busy_phones, active_per_tenant = set(), {}
        for c in self.store.in_flight_calls():
            busy_phones.add(c["phone"])
            active_per_tenant[c["tenant_id"]] = active_per_tenant.get(c["tenant_id"], 0) + 1
        free = {t: cap - active_per_tenant.get(t, 0) for t, cap in self.cfg.tenants.items()}
        real = time.time()
        cands = [c for c in self.store.candidates()
                 if self.hold.get((c.campaign_id, c.lead_id), 0) <= real]
        for cand in select_dials(cands, now, self.cfg.windows, free, busy_phones,
                                 self.store.dnd_phones(), END_MARGIN):
            rid = self.store.begin_dial(cand, self.worker_id, self.cfg.tenants[cand.tenant_id])
            if rid is None:  # another dispatcher claimed this lead, slot or phone first
                continue
            self.tasks[rid] = asyncio.create_task(self._dial(rid, cand))

    def reconcile(self, now):
        # Recovery for crashes and lost webhooks:
        #   dialing with no task running  -> interrupted mid-dial; resolve by request_id
        #   active longer than any call   -> webhook late or lost; poll the call
        real = time.time()
        live = self.store.live_workers(real, LEASE_REAL_S)
        for c in self.store.in_flight_calls():
            rid = c["request_id"]
            if rid in self.tasks:
                continue
            if c["state"] == "dialing":
                owner = c["owner"]
                if owner and owner != self.worker_id and owner in live:
                    continue  # another live dispatcher is still placing this call
                self.tasks[rid] = asyncio.create_task(self._resolve(rid))
            elif c["state"] == "active" and c["call_sid"]:
                created = c["created_at"]
                old = (created is None or now - _parse(created) > POLL_AFTER
                       or rid in self.check_on_start)
                if old and real - self.last_poll.get(rid, 0) > POLL_EVERY_REAL_S:
                    self.last_poll[rid] = real
                    self.tasks[rid] = asyncio.create_task(self._poll(rid, c["call_sid"]))

    # --- side effects ---
    async def _dial(self, rid: str, cand: Candidate):
        try:
            res = await self.provider.create_call({
                "request_id": rid, "campaign_id": cand.campaign_id, "lead_id": cand.lead_id,
                "phone": cand.phone, "callback_url": self.callback_url})
            if res.kind == "accepted":
                self._accepted(rid, res.call)
                event("dialled", request_id=rid, kind=cand.kind, http=res.http_status)
            elif res.kind == "not_placed":
                self.store.mark_not_placed(rid)
                event("not_placed", request_id=rid, http=res.http_status)
            elif res.kind == "unknown":
                event("ambiguous", request_id=rid, http=res.http_status, detail=res.detail[:120])
                await self._resolve_now(rid)
            else:  # 4xx: a rule was broken. Should not happen; log it and back off
                self.store.mark_not_placed(rid)
                self.hold[(cand.campaign_id, cand.lead_id)] = time.time() + REJECT_HOLD_REAL_S
                log.error(json.dumps({"msg": "REJECTED", "request_id": rid, "http": res.http_status,
                                      "detail": res.detail[:300]}))
        except Exception:
            log.exception("dial failed for %s; will resolve by request_id", rid)
        finally:
            self.tasks.pop(rid, None)

    async def _resolve(self, rid: str):
        try:
            await self._resolve_now(rid)
        except Exception as e:
            event("resolve_failed", request_id=rid, error=repr(e))  # stays dialing; retried next tick
        finally:
            self.tasks.pop(rid, None)

    async def _resolve_now(self, rid: str):
        # Outcome unknown: the provider is the source of truth. Reusing the request_id is safe either way.
        call = await self.provider.find_by_request_id(rid)
        if call is None:
            self.store.mark_not_placed(rid)
            event("resolved", request_id=rid, placed=False)
        else:
            self._accepted(rid, call)
            event("resolved", request_id=rid, placed=True)

    async def _poll(self, rid: str, sid: str):
        self.check_on_start.discard(rid)
        try:
            call = await self.provider.get_call(sid)
            if call and call.get("state") == "ended" and call.get("result"):
                if self.store.apply_result(call["result"]):
                    event("recovered_lost_webhook", request_id=rid)
        except Exception as e:
            event("poll_failed", request_id=rid, error=repr(e))
        finally:
            self.tasks.pop(rid, None)

    def _accepted(self, rid: str, call: dict):
        self.store.mark_accepted(rid, call["call_sid"], call.get("created_at"))
        if call.get("state") == "ended" and call.get("result"):
            self.store.apply_result(call["result"])

    # --- webhooks ---
    def handle_webhook(self, body: bytes, signature: Optional[str]) -> tuple[int, dict]:
        if not verify_signature(self.cfg.webhook_secret, body, signature):
            return 401, {"error": "bad_signature"}
        try:
            result = json.loads(body)
        except ValueError:
            return 400, {"error": "invalid_json"}
        if result.get("event") != "call.completed":
            return 200, {"ignored": True}
        applied = self.store.apply_result(result)
        event("webhook", request_id=result.get("request_id"), status=result.get("status"),
              disposition=result.get("disposition"), applied=applied)
        return 200, {"applied": applied}

    # --- output ---
    def write_final_state(self):
        tmp = self.out_path + ".tmp"
        with open(tmp, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=["campaign_id", "lead_id", "final_state", "attempts",
                                              "last_status", "last_disposition"], lineterminator="\n")
            w.writeheader()
            w.writerows(self.store.final_rows())
        os.replace(tmp, self.out_path)

    def status(self) -> dict:
        rows = self.store.db.execute(
            "SELECT campaign_id, state, COUNT(*) n FROM leads GROUP BY 1, 2").fetchall()
        out: dict = {}
        for r in rows:
            out.setdefault(r["campaign_id"], {})[r["state"]] = r["n"]
        return {"sim_now": self.clock.now().isoformat() if self.clock else None,
                "in_flight": len(self.store.in_flight_calls()), "campaigns": out}


def _parse(s: str) -> datetime:
    return datetime.fromisoformat(s)


def build_app(d: Dispatcher) -> FastAPI:
    app = FastAPI(title="Campaign dispatcher")

    @app.post("/webhooks/telephony")
    async def webhook(req: Request):
        code, body = d.handle_webhook(await req.body(), req.headers.get("X-AU-Signature"))
        return JSONResponse(body, status_code=code)

    @app.get("/status")
    async def status():
        return d.status()

    return app


async def serve(d: Dispatcher, host: str, port: int):
    server = uvicorn.Server(uvicorn.Config(build_app(d), host=host, port=port, log_level="warning"))
    server_task = asyncio.create_task(server.serve())
    # The webhook port doubles as a single-instance lock: exit before dialling if it is taken.
    while not server.started:
        if server_task.done():
            raise SystemExit(f"could not bind webhook port {port}; is another dispatcher running?")
        await asyncio.sleep(0.01)
    try:
        await d.run()
    finally:
        server.should_exit = True
        await server_task
