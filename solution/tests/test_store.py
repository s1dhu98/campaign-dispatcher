# State machine tests: attempt slots, duplicate results, DND handling and crash recovery.
import pytest

from dispatcher.rules import Candidate
from dispatcher.store import Store

POLICY = {"no_answer_minutes": 60, "busy_minutes": 60, "failed_minutes": 15}
PHONE = "+919876543210"


@pytest.fixture
def store(tmp_path):
    s = Store(str(tmp_path / "t.db"), POLICY)
    s.load_leads([
        {"campaign_id": "c1", "lead_id": "l1", "tenant_id": "t", "phone": PHONE, "max_attempts": 3},
        {"campaign_id": "c2", "lead_id": "l2", "tenant_id": "t", "phone": PHONE, "max_attempts": 3},
        {"campaign_id": "c1", "lead_id": "l3", "tenant_id": "t", "phone": "+917000000000", "max_attempts": 3},
    ])
    return s


def cand(s, cid, lid):
    return next(c for c in s.candidates() if (c.campaign_id, c.lead_id) == (cid, lid))


def result(rid, status="no_answer", disposition=None, sid="CA1", ended="2026-11-12T12:00:00+05:30",
           callback_at=None):
    cid, lid, _ = rid.split(":")
    return {"event": "call.completed", "call_sid": sid, "request_id": rid, "campaign_id": cid,
            "lead_id": lid, "phone": PHONE, "status": status, "disposition": disposition,
            "callback_at": callback_at, "started_at": "2026-11-12T11:58:00+05:30", "ended_at": ended}


def dial_and_end(s, cid, lid, sid, **kw):
    rid = s.begin_dial(cand(s, cid, lid))
    s.mark_accepted(rid, sid, "2026-11-12T11:58:00+05:30")
    assert s.apply_result(result(rid, sid=sid, **kw))
    return rid


def test_request_id_is_one_per_attempt_slot(store):
    rid = store.begin_dial(cand(store, "c1", "l1"))
    assert rid == "c1:l1:1"
    store.mark_not_placed(rid)                       # e.g. a 503
    assert store.attempts("c1", "l1") == 0           # R4: not an attempt
    assert store.begin_dial(cand(store, "c1", "l1")) == "c1:l1:1"   # same slot, same id


def test_lead_in_flight_is_not_a_candidate_and_holds_its_phone(store):
    store.begin_dial(cand(store, "c1", "l1"))
    leads = {(c.campaign_id, c.lead_id) for c in store.candidates()}
    assert ("c1", "l1") not in leads
    assert {c["phone"] for c in store.in_flight_calls()} == {PHONE}


def test_duplicate_webhook_is_harmless(store):
    rid = store.begin_dial(cand(store, "c1", "l1"))
    store.mark_accepted(rid, "CA1", None)
    assert store.apply_result(result(rid)) is True
    assert store.apply_result(result(rid)) is False
    assert store.attempts("c1", "l1") == 1
    assert store.db.execute("SELECT COUNT(*) FROM webhooks").fetchone()[0] == 2   # both logged


def test_webhook_before_201_then_201_does_not_regress(store):
    rid = store.begin_dial(cand(store, "c1", "l1"))
    assert store.apply_result(result(rid))           # arrives while we still say 'dialing'
    store.mark_accepted(rid, "CA1", None)            # the late 201
    assert store.get_call(rid)["state"] == "ended"
    assert store.attempts("c1", "l1") == 1


def test_no_answer_schedules_retry(store):
    dial_and_end(store, "c1", "l1", "CA1")
    c = cand(store, "c1", "l1")
    assert c.kind == "retry"
    assert c.eligible_at.isoformat() == "2026-11-12T13:00:00+05:30"
    assert store.begin_dial(c) == "c1:l1:2"


def test_three_unanswered_calls_exhaust(store):
    for i in range(1, 4):
        dial_and_end(store, "c1", "l1", f"CA{i}")
    rows = {(r["campaign_id"], r["lead_id"]): r for r in store.final_rows()}
    assert rows[("c1", "l1")]["final_state"] == "exhausted"
    assert rows[("c1", "l1")]["attempts"] == 3
    assert rows[("c1", "l1")]["last_status"] == "no_answer"


def test_dnd_completes_lead_and_blocks_same_phone_in_other_campaign(store):
    dial_and_end(store, "c1", "l1", "CA1", status="completed", disposition="dnd")
    states = {(r["campaign_id"], r["lead_id"]): r["final_state"] for r in store.final_rows()}
    assert states[("c1", "l1")] == "completed"
    assert states[("c2", "l2")] == "dnd_blocked"
    assert states[("c1", "l3")] == "pending"         # different phone, untouched
    assert PHONE in store.dnd_phones()


def test_dnd_does_not_downgrade_exhausted_or_completed(store):
    for i in range(1, 4):
        dial_and_end(store, "c2", "l2", f"CB{i}")    # l2 exhausted first
    dial_and_end(store, "c1", "l1", "CA1", status="completed", disposition="dnd")
    states = {(r["campaign_id"], r["lead_id"]): r["final_state"] for r in store.final_rows()}
    assert states[("c2", "l2")] == "exhausted"


def test_state_survives_reopening_the_database(store, tmp_path):
    rid = store.begin_dial(cand(store, "c1", "l1"))   # then "kill -9"
    reopened = Store(str(tmp_path / "t.db"), POLICY)
    reopened.load_leads([{"campaign_id": "c1", "lead_id": "l1", "tenant_id": "t", "phone": PHONE,
                          "max_attempts": 3}])         # re-loading fixtures changes nothing
    assert [c["request_id"] for c in reopened.in_flight_calls()] == [rid]
    assert reopened.pending_count() == 3


def test_claim_rechecks_shared_state_for_a_second_dispatcher(store):
    # Two dispatchers pick candidates from the same snapshot; only the first claim may win.
    a, b = cand(store, "c1", "l1"), cand(store, "c2", "l2")       # same phone, other campaign
    assert store.begin_dial(a, owner="w1") == "c1:l1:1"
    assert store.begin_dial(a, owner="w2") is None                 # lead already in flight
    assert store.begin_dial(b, owner="w2") is None                 # phone already in flight (R3)


def test_claim_respects_tenant_cap_across_dispatchers(store):
    store.begin_dial(cand(store, "c1", "l1"), owner="w1", tenant_cap=1)
    assert store.begin_dial(cand(store, "c1", "l3"), owner="w2", tenant_cap=1) is None   # R2
    assert store.begin_dial(cand(store, "c1", "l3"), owner="w2", tenant_cap=2) == "c1:l3:1"
