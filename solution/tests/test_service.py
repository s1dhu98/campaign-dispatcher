# Dispatcher tests with a fake provider and fake clock: signatures, 503/504 handling, restarts,
# lost webhooks and the concurrency limit.
import asyncio
import hashlib
import hmac
import json
import time
from datetime import datetime, timedelta

import pytest

from dispatcher.config import Config
from dispatcher.provider import DialResult
from dispatcher.rules import IST, Window
from dispatcher.service import Dispatcher
from dispatcher.store import Store

SECRET = "whsec_test"
POLICY = {"no_answer_minutes": 60, "busy_minutes": 60, "failed_minutes": 15}


class FakeClock:
    def __init__(self, t):
        self.t = t

    def now(self):
        return self.t


class FakeProvider:
    # Records POSTs. script[request_id] lists the outcomes to return, in order.
    def __init__(self):
        self.posts, self.placed, self.script = [], {}, {}

    async def create_call(self, body):
        rid = body["request_id"]
        self.posts.append(rid)
        kind = (self.script.get(rid) or ["accepted"]).pop(0)
        if kind == "accepted" or kind == "lost_response":
            self.placed.setdefault(rid, {"call_sid": f"CA_{rid}", "request_id": rid,
                                         "state": "active", "created_at": None})
        if kind == "accepted":
            return DialResult("accepted", self.placed[rid], 201)
        if kind == "lost_response":          # placed, but we get a 504
            return DialResult("unknown", http_status=504)
        if kind == "unknown":                # not placed, but we get a 504
            return DialResult("unknown", http_status=504)
        return DialResult(kind, http_status=503)

    async def find_by_request_id(self, rid):
        return self.placed.get(rid)

    async def get_call(self, sid):
        for c in self.placed.values():
            if c["call_sid"] == sid:
                return c
        return None


def make(tmp_path, leads=4, max_calls=2):
    window = Window.effective({"start": "09:00", "end": "21:00",
                               "days": ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]},
                              {"start": "09:00", "end": "21:00"})
    lead_rows = [{"campaign_id": "c1", "lead_id": f"l{i}", "tenant_id": "t",
                  "phone": f"+9190000000{i:02d}", "max_attempts": 3} for i in range(leads)]
    cfg = Config({}, {"t": max_calls}, {"c1": {}}, {"c1": window}, POLICY, SECRET, lead_rows)
    store = Store(str(tmp_path / "d.db"), POLICY)
    store.load_leads(lead_rows)
    p = FakeProvider()
    d = Dispatcher(cfg, store, p, "http://x/webhooks", str(tmp_path / "out.csv"))
    d.clock = FakeClock(datetime(2026, 11, 12, 12, 0, tzinfo=IST))
    return d, store, p


async def settle(d):
    while d.tasks:
        await asyncio.gather(*list(d.tasks.values()))


def signed(body: dict):
    raw = json.dumps(body).encode()
    return raw, hmac.new(SECRET.encode(), raw, hashlib.sha256).hexdigest()


def ended(rid, status="no_answer", disposition=None):
    return {"event": "call.completed", "call_sid": f"CA_{rid}", "request_id": rid, "status": status,
            "disposition": disposition, "callback_at": None,
            "started_at": "2026-11-12T12:00:00+05:30", "ended_at": "2026-11-12T12:01:00+05:30"}


def test_webhook_signature_is_checked(tmp_path):
    d, _, _ = make(tmp_path)
    raw, sig = signed({"event": "call.completed"})
    assert d.handle_webhook(raw, None)[0] == 401
    assert d.handle_webhook(raw, "0" * 64)[0] == 401
    assert d.handle_webhook(raw + b" ", sig)[0] == 401     # body tampered
    assert d.handle_webhook(raw, sig)[0] == 200


def test_concurrency_limit_holds_across_ticks(tmp_path):
    async def go():
        d, store, p = make(tmp_path, leads=4, max_calls=2)
        for _ in range(3):
            d.schedule(d.clock.now())
            await settle(d)
        assert len(p.posts) == 2                      # nothing ended, so no new slots
        raw, sig = signed(ended(p.posts[0]))
        assert d.handle_webhook(raw, sig) == (200, {"applied": True})
        d.schedule(d.clock.now())
        await settle(d)
        assert len(p.posts) == 3                      # exactly one slot freed
    asyncio.run(go())


def test_503_is_not_an_attempt_and_is_retried_with_the_same_id(tmp_path):
    async def go():
        d, store, p = make(tmp_path, leads=1)
        p.script["c1:l0:1"] = ["not_placed", "accepted"]
        d.schedule(d.clock.now()); await settle(d)
        assert store.attempts("c1", "l0") == 0
        d.schedule(d.clock.now()); await settle(d)
        assert p.posts == ["c1:l0:1", "c1:l0:1"]
        assert store.attempts("c1", "l0") == 1
    asyncio.run(go())


@pytest.mark.parametrize("placed", [True, False])
def test_ambiguous_504_is_resolved_by_request_id(tmp_path, placed):
    async def go():
        d, store, p = make(tmp_path, leads=1)
        p.script["c1:l0:1"] = ["lost_response" if placed else "unknown"]
        d.schedule(d.clock.now()); await settle(d)
        assert store.get_call("c1:l0:1")["state"] == ("active" if placed else "not_placed")
        assert store.attempts("c1", "l0") == (1 if placed else 0)
    asyncio.run(go())


def test_restart_mid_dial_resolves_without_a_second_post(tmp_path):
    async def go():
        d, store, p = make(tmp_path, leads=1)
        # Crash right after POST was sent: the provider placed the call, we never saw the 201.
        rid = store.begin_dial(store.candidates()[0])
        p.placed[rid] = {"call_sid": "CA_x", "request_id": rid, "state": "active", "created_at": None}
        d2 = Dispatcher(d.cfg, Store(str(tmp_path / "d.db"), POLICY), p, d.callback_url, d.out_path)
        d2.clock = d.clock
        d2.reconcile(d2.clock.now()); await settle(d2)
        d2.schedule(d2.clock.now()); await settle(d2)
        assert p.posts == []                              # never re-POSTed
        assert d2.store.get_call(rid)["state"] == "active"
    asyncio.run(go())


def test_lost_webhook_is_recovered_by_polling(tmp_path):
    async def go():
        d, store, p = make(tmp_path, leads=1)
        d.schedule(d.clock.now()); await settle(d)
        rid = p.posts[0]
        p.placed[rid].update(state="ended", result=ended(rid, "completed", "interested"))
        store.db.execute("UPDATE calls SET created_at=?", ("2026-11-12T12:00:00+05:30",))
        d.clock.t += timedelta(minutes=10)                 # longer than any call can last
        d.reconcile(d.clock.now()); await settle(d)
        assert store.get_call(rid)["state"] == "ended"
        assert store.pending_count() == 0
    asyncio.run(go())


def test_calls_active_at_restart_are_polled_immediately(tmp_path):
    async def go():
        d, store, p = make(tmp_path, leads=1)
        d.schedule(d.clock.now()); await settle(d)
        rid = p.posts[0]
        store.db.execute("UPDATE calls SET created_at=?", ("2026-11-12T12:00:00+05:30",))
        # The call ended while the dispatcher was down, and its webhook was never received.
        p.placed[rid].update(state="ended", result=ended(rid, "completed", "interested"))
        d2 = Dispatcher(d.cfg, Store(str(tmp_path / "d.db"), POLICY), p, d.callback_url, d.out_path)
        d2.clock = d.clock                                  # no time has passed
        d2.check_on_start = {c["request_id"] for c in d2.store.in_flight_calls()}
        d2.reconcile(d2.clock.now()); await settle(d2)
        assert d2.store.get_call(rid)["state"] == "ended"
        assert d2.store.pending_count() == 0
    asyncio.run(go())


def test_other_live_dispatchers_dials_are_left_alone(tmp_path):
    async def go():
        d, store, p = make(tmp_path, leads=1)
        rid = store.begin_dial(store.candidates()[0], owner="other")
        store.heartbeat("other", time.time())
        d.reconcile(d.clock.now()); await settle(d)
        assert store.get_call(rid)["state"] == "dialing"          # still theirs, untouched
        store.heartbeat("other", time.time() - 60)                 # now they look dead
        d.reconcile(d.clock.now()); await settle(d)
        assert store.get_call(rid)["state"] == "not_placed"        # resolved by request_id
    asyncio.run(go())
