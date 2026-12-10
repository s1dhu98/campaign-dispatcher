# Scheduling rules (R1-R9). Pure functions: no I/O and no clock reads. The current time is always
# passed in, which keeps the rules deterministic and easy to test.
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time, timedelta, timezone
from typing import Iterable, Optional

IST = timezone(timedelta(hours=5, minutes=30))
DAYS = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
TERMINAL = {"interested", "not_interested", "wrong_number", "dnd"}

# R6 dialling priority: due callbacks, then retries, then fresh leads (lower value first).
PRIORITY = {"callback": 0, "retry": 1, "fresh": 2}


def _hm(s: str) -> time:
    h, m = s.split(":")
    return time(int(h), int(m))


@dataclass(frozen=True)
class Window:
    # Calls may start within [start, end) IST on the listed days.
    start: time
    end: time
    days: frozenset

    @staticmethod
    def effective(campaign_window: dict, regulatory: dict) -> "Window":
        # R1: campaign window intersected with the 09:00-21:00 regulatory window.
        start = max(_hm(campaign_window["start"]), _hm(regulatory["start"]))
        end = min(_hm(campaign_window["end"]), _hm(regulatory["end"]))
        return Window(start, end, frozenset(campaign_window["days"]))

    def _bounds(self, day: datetime) -> tuple[datetime, datetime]:
        d = day.astimezone(IST)
        s = d.replace(hour=self.start.hour, minute=self.start.minute, second=0, microsecond=0)
        e = d.replace(hour=self.end.hour, minute=self.end.minute, second=0, microsecond=0)
        return s, e

    def can_start(self, now: datetime, end_margin: timedelta = timedelta(0)) -> bool:
        # end_margin keeps new calls away from the closing edge, so request latency
        # cannot push a call start past the close.
        lt = now.astimezone(IST)
        if DAYS[lt.weekday()] not in self.days:
            return False
        s, e = self._bounds(lt)
        return s <= lt < e - end_margin

    def next_open(self, t: datetime) -> datetime:
        # Earliest instant >= t at which a call may start.
        lt = t.astimezone(IST)
        for d in range(0, 8):
            day = lt + timedelta(days=d)
            if DAYS[day.weekday()] not in self.days:
                continue
            s, e = self._bounds(day)
            if d == 0:
                if lt < s:
                    return s
                if lt < e:
                    return lt
                continue
            return s
        raise ValueError("window has no open days")


def retry_wait(status: str, retry_policy: dict) -> Optional[timedelta]:
    # R5: wait time after an unanswered call; None for statuses that are not retried.
    if status in ("no_answer", "busy", "failed"):
        return timedelta(minutes=retry_policy[f"{status}_minutes"])
    return None


@dataclass(frozen=True)
class Outcome:
    state: str                       # pending | completed | exhausted | dnd_blocked
    kind: Optional[str] = None       # for pending: callback | retry
    eligible_at: Optional[datetime] = None


def decide_after_call(status: str, disposition: Optional[str], ended_at: datetime,
                      callback_at: Optional[datetime], attempts: int, max_attempts: int,
                      phone_is_dnd: bool, retry_policy: dict) -> Outcome:
    # Lead transition after a call ends. Precedence (R9): completed > exhausted > dnd_blocked.
    if disposition in TERMINAL:
        return Outcome("completed")
    if attempts >= max_attempts:
        return Outcome("exhausted")
    if phone_is_dnd:
        return Outcome("dnd_blocked")
    if disposition == "callback_requested" and callback_at is not None:
        return Outcome("pending", "callback", callback_at)
    wait = retry_wait(status, retry_policy)
    if wait is None:
        # Not produced by this provider; handled defensively like no_answer.
        wait = timedelta(minutes=retry_policy["no_answer_minutes"])
    return Outcome("pending", "retry", ended_at + wait)


@dataclass(frozen=True)
class Candidate:
    campaign_id: str
    lead_id: str
    tenant_id: str
    phone: str
    kind: str                         # callback | retry | fresh
    eligible_at: Optional[datetime]   # None for fresh leads


def sort_key(c: Candidate):
    # Priority first, then the oldest due time.
    due = c.eligible_at.timestamp() if c.eligible_at else float("-inf")
    return (PRIORITY[c.kind], due, c.campaign_id, c.lead_id)


def is_due(c: Candidate, now: datetime) -> bool:
    return c.eligible_at is None or c.eligible_at <= now


def select_dials(candidates: Iterable[Candidate], now: datetime, windows: dict[str, Window],
                 free_slots: dict[str, int], busy_phones: set[str], dnd_phones: set[str],
                 end_margin: timedelta = timedelta(0)) -> list[Candidate]:
    # Selects the leads to dial now. Candidates are pending leads with attempts left and no call in
    # flight. Applies R1 (window), R2 (tenant slots), R3 (one call per phone), R5/R6 (due time and
    # priority) and R8 (DND).
    free = dict(free_slots)
    phones = set(busy_phones)
    picked = []
    for c in sorted(candidates, key=sort_key):
        if free.get(c.tenant_id, 0) <= 0:
            continue
        if c.phone in phones or c.phone in dnd_phones:
            continue
        if not is_due(c, now):
            continue
        if not windows[c.campaign_id].can_start(now, end_margin):
            continue
        picked.append(c)
        free[c.tenant_id] -= 1
        phones.add(c.phone)
    return picked
