# Scheduling rule tests. Times are passed in explicitly; nothing depends on the mock or a real clock.
from datetime import datetime, timedelta

import pytest

from dispatcher.rules import IST, Candidate, Window, decide_after_call, select_dials

REG = {"start": "09:00", "end": "21:00"}
WEEKDAYS = ["mon", "tue", "wed", "thu", "fri"]
ZEN = Window.effective({"start": "09:30", "end": "18:00", "days": WEEKDAYS}, REG)
ALLWEEK = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
POLICY = {"no_answer_minutes": 60, "busy_minutes": 60, "failed_minutes": 15}


def ist(s: str) -> datetime:
    # Parses "YYYY-MM-DD HH:MM" as IST. 12 Nov 2026 is a Thursday.
    return datetime.fromisoformat(s).replace(tzinfo=IST)


# ---------------------------------------------------------------- window maths (R1)
def test_effective_window_is_clipped_to_regulatory_hours():
    w = Window.effective({"start": "07:00", "end": "23:00", "days": ALLWEEK}, REG)
    assert w.can_start(ist("2026-11-12 09:00"))
    assert not w.can_start(ist("2026-11-12 08:59"))
    assert w.can_start(ist("2026-11-12 20:59"))
    assert not w.can_start(ist("2026-11-12 21:00"))


@pytest.mark.parametrize("t, ok", [
    ("2026-11-12 09:29", False),   # before campaign open
    ("2026-11-12 09:30", True),    # start is inclusive
    ("2026-11-12 17:59", True),
    ("2026-11-12 18:00", False),   # end is exclusive
    ("2026-11-14 12:00", False),   # Saturday is not a zen day
])
def test_can_start(t, ok):
    assert ZEN.can_start(ist(t)) is ok


def test_end_margin_stops_calls_just_before_close():
    assert ZEN.can_start(ist("2026-11-12 17:58:30"))
    assert not ZEN.can_start(ist("2026-11-12 17:59:30"), end_margin=timedelta(seconds=60))


def test_window_uses_ist_even_for_utc_input():
    utc_noon = datetime.fromisoformat("2026-11-12T06:30:00+00:00")  # = 12:00 IST
    assert ZEN.can_start(utc_noon)
    utc_late = datetime.fromisoformat("2026-11-12T13:00:00+00:00")  # = 18:30 IST
    assert not ZEN.can_start(utc_late)


@pytest.mark.parametrize("t, expected", [
    ("2026-11-12 08:00", "2026-11-12 09:30"),   # earlier the same day
    ("2026-11-12 12:00", "2026-11-12 12:00"),   # already open
    ("2026-11-12 18:30", "2026-11-13 09:30"),   # after close -> next day
    ("2026-11-13 18:00", "2026-11-16 09:30"),   # Friday close -> Monday
    ("2026-11-14 10:00", "2026-11-16 09:30"),   # Saturday -> Monday
])
def test_next_open(t, expected):
    assert ZEN.next_open(ist(t)) == ist(expected)


# ---------------------------------------------------------------- next eligible time (R5-R9)
def decide(status, disposition=None, attempts=1, dnd=False, callback_at=None):
    return decide_after_call(status, disposition, ist("2026-11-12 10:00"), callback_at,
                             attempts, 3, dnd, POLICY)


@pytest.mark.parametrize("status, minutes", [("no_answer", 60), ("busy", 60), ("failed", 15)])
def test_retry_waits_are_measured_from_ended_at(status, minutes):
    out = decide(status)
    assert (out.state, out.kind) == ("pending", "retry")
    assert out.eligible_at == ist("2026-11-12 10:00") + timedelta(minutes=minutes)


def test_callback_is_due_at_callback_at():
    cb = ist("2026-11-12 13:15")
    out = decide("completed", "callback_requested", callback_at=cb)
    assert (out.state, out.kind, out.eligible_at) == ("pending", "callback", cb)


@pytest.mark.parametrize("disp", ["interested", "not_interested", "wrong_number", "dnd"])
def test_terminal_dispositions_complete_the_lead(disp):
    assert decide("completed", disp).state == "completed"


def test_third_unanswered_attempt_exhausts():
    assert decide("no_answer", attempts=3).state == "exhausted"


def test_callback_on_last_attempt_exhausts():
    assert decide("completed", "callback_requested", attempts=3,
                  callback_at=ist("2026-11-12 11:00")).state == "exhausted"


def test_precedence_completed_beats_exhausted():
    assert decide("completed", "interested", attempts=3).state == "completed"


def test_dnd_phone_blocks_but_exhausted_wins():
    assert decide("no_answer", attempts=1, dnd=True).state == "dnd_blocked"
    assert decide("no_answer", attempts=3, dnd=True).state == "exhausted"


# ---------------------------------------------------------------- selection and priority (R2, R3, R6, R8)
ACME_A = Window.effective({"start": "10:00", "end": "19:00", "days": ALLWEEK}, REG)
WINDOWS = {"camp_a": ACME_A, "camp_b": ACME_A, "zen": ZEN}
NOW = ist("2026-11-12 12:00")


def cand(lead, kind="fresh", eligible=None, campaign="camp_a", tenant="acme", phone=None):
    return Candidate(campaign, lead, tenant, phone or f"+91{abs(hash(lead)) % 10**10:010d}", kind,
                     ist(eligible) if eligible else None)


def pick(cands, free=None, busy=(), dnd=(), now=NOW):
    return [c.lead_id for c in select_dials(cands, now, WINDOWS, free or {"acme": 10, "zen": 10},
                                            set(busy), set(dnd))]


def test_priority_callbacks_then_retries_then_fresh():
    cands = [cand("fresh1"), cand("retry1", "retry", "2026-11-12 11:00"),
             cand("cb1", "callback", "2026-11-12 11:30")]
    assert pick(cands, free={"acme": 2}) == ["cb1", "retry1"]
    assert pick(cands, free={"acme": 3}) == ["cb1", "retry1", "fresh1"]


def test_older_due_time_goes_first_within_a_priority():
    cands = [cand("late", "retry", "2026-11-12 11:50"), cand("early", "retry", "2026-11-12 10:10")]
    assert pick(cands, free={"acme": 1}) == ["early"]


def test_not_yet_due_is_skipped():
    assert pick([cand("cb", "callback", "2026-11-12 12:30")]) == []


def test_concurrency_limit_is_shared_across_a_tenants_campaigns():
    cands = [cand("a1", campaign="camp_a"), cand("b1", campaign="camp_b"),
             cand("a2", campaign="camp_a"), cand("z1", campaign="zen", tenant="zen")]
    assert pick(cands, free={"acme": 2, "zen": 1}) == ["a1", "a2", "z1"]  # zen unaffected
    assert pick(cands, free={"acme": 0, "zen": 1}) == ["z1"]


def test_one_call_per_phone_across_campaigns():
    same = "+919999999999"
    cands = [cand("a1", phone=same, campaign="camp_a"), cand("b1", phone=same, campaign="camp_b")]
    assert pick(cands) == ["a1"]
    assert pick(cands, busy=[same]) == []


def test_dnd_phone_is_never_dialled():
    assert pick([cand("a1", phone="+918888888888")], dnd=["+918888888888"]) == []


def test_callback_outside_window_waits_for_next_opening():
    # Zen closes at 18:00; a callback due at 18:30 Thursday must wait until Friday 09:30
    cb = cand("z1", "callback", "2026-11-12 18:30", campaign="zen", tenant="zen")
    assert pick([cb], now=ist("2026-11-12 19:00")) == []
    assert pick([cb], now=ist("2026-11-13 09:29")) == []
    assert pick([cb], now=ist("2026-11-13 09:30")) == ["z1"]


def test_due_callback_beats_fresh_lead_even_if_fresh_is_older():
    cands = [cand("fresh"), cand("cb", "callback", "2026-11-12 11:59")]
    assert pick(cands, free={"acme": 1}) == ["cb"]
