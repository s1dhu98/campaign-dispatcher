# HTTP client for the telephony provider, and the simulated clock.
from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Optional

import httpx


@dataclass
class SimClock:
    # sim_now = sim_epoch + (real_now - real_epoch) * speed. Computed locally rather than
    # polling /v1/clock on every tick.
    sim_epoch: datetime
    real_epoch: float
    speed: float

    def now(self) -> datetime:
        return self.sim_epoch + timedelta(seconds=(time.time() - self.real_epoch) * self.speed)


@dataclass
class DialResult:
    kind: str                     # accepted | not_placed | unknown | rejected
    call: Optional[dict] = None   # provider's call body when accepted
    http_status: Optional[int] = None
    detail: str = ""


class Provider:
    def __init__(self, base_url: str, timeout: float = 15.0):
        # The provider can take ~2s before returning a 504, so the timeout stays well above that.
        self.http = httpx.AsyncClient(base_url=base_url, timeout=timeout)

    async def close(self):
        await self.http.aclose()

    async def clock(self) -> SimClock:
        r = await self.http.get("/v1/clock")
        r.raise_for_status()
        j = r.json()
        return SimClock(datetime.fromisoformat(j["sim_epoch"]), float(j["real_epoch"]), float(j["speed"]))

    async def create_call(self, body: dict) -> DialResult:
        try:
            r = await self.http.post("/v1/calls", json=body)
        except httpx.TimeoutException as e:
            # The request may have reached the provider: treat as an unknown outcome (like a 504).
            return DialResult("unknown", detail=f"timeout: {e!r}")
        except httpx.TransportError as e:
            # Delivery cannot be ruled out, so this is also an unknown outcome.
            return DialResult("unknown", detail=f"transport: {e!r}")
        if r.status_code in (200, 201):
            return DialResult("accepted", r.json(), r.status_code)
        if r.status_code == 503:
            return DialResult("not_placed", http_status=503, detail=r.text)
        if r.status_code == 504 or r.status_code >= 500:
            return DialResult("unknown", http_status=r.status_code, detail=r.text)
        return DialResult("rejected", http_status=r.status_code, detail=r.text)

    async def find_by_request_id(self, request_id: str) -> Optional[dict]:
        # Returns None if no call exists for this request_id. Transport errors propagate; the caller retries.
        r = await self.http.get("/v1/calls", params={"request_id": request_id})
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    async def get_call(self, call_sid: str) -> Optional[dict]:
        r = await self.http.get(f"/v1/calls/{call_sid}")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()
