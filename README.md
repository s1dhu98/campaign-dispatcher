# Durable Campaign Dispatcher

A crash-safe outbound calling dispatcher. It decides **who to call and when**, places calls
through a telephony provider, processes result webhooks, and keeps every compliance rule even
when the provider misbehaves or the process is killed with `kill -9`.

Built in Python with asyncio, FastAPI and SQLite.

## Highlights
- **At-most-once dialling.** Every attempt has a deterministic `request_id`, written to the
  database *before* the HTTP call. After a crash, a 504 or a timeout, the attempt is resolved by
  that id and retried with the same id, so the same attempt can never be placed twice.
- **Crash recovery.** Restart with the same command and it resumes from the database: no lost
  leads, no double dials.
- **Rule enforcement:** calling windows, per-tenant concurrency shared across campaigns, one
  active call per phone number, attempt limits, retry back-off, callback priority, and global
  DND.
- **Resilient to a hostile provider:** handles transient 503s, ambiguous 504s, duplicated
  webhooks, webhooks that arrive before the API response, and lost webhooks (recovered by
  polling). Webhook signatures are verified with HMAC.
- **Scales out.** Several dispatchers can share one database: claims are atomic and each
  dispatcher's in-flight calls are protected by a heartbeat lease.
- **Testable rules.** Scheduling logic is pure functions driven by a fake clock; 53 tests run
  in under a second.

## Results
200 leads across 3 campaigns and 2 tenants, against the provider simulator:

| Run | Random `kill -9`s | Violations | Final state matches provider |
|---|---|---|---|
| No injected failures | 0 | 0 | ✅ 200/200 |
| Failures on | 8 | 0 | ✅ 200/200 |
| Failures doubled | 14 | 0 | ✅ 200/200 |
| Failures on, new seed | 10 | 0 | ✅ 200/200 |
| **Two dispatchers**, one database | 10 | 0 | ✅ 200/200 |

The longest run absorbed 37 ambiguous 504s, 27 lost webhooks and 82 duplicate deliveries.
Peak concurrency stayed exactly at each tenant's limit.

## How it works
```
                ┌──────────── one asyncio process ────────────┐
 fixtures ───▶  │  scheduler (every 20 ms)    webhook receiver │ ◀── provider webhooks
                │   1. reconcile uncertain     (HMAC verified) │
                │   2. pick due leads                │         │
                │   3. persist, then POST ───────────┼────────▶│ ──▶ provider API
                │            │                       │         │
                │            ▼                       ▼         │
                │        SQLite: leads · calls · dnd_phones    │
                └──────────────────────────────────────────────┘
```

1. **Persist, then act.** A call is saved as `dialing` and committed before the POST is sent.
2. **Resolve uncertainty.** A 504, timeout or crash leaves the call `dialing`; it is looked up
   by `request_id` and becomes `active` or `not_placed`.
3. **Uncertain means busy.** Calls in `dialing` or `active` hold a tenant slot and their phone
   number, so the limits hold even when the outcome is unknown.
4. **Apply results once.** Webhook and poll results are idempotent; duplicates change nothing.
5. **Prioritise.** Due callbacks, then retries, then fresh leads, oldest first.

A lead ends as `completed`, `exhausted` or `dnd_blocked` (in that order of precedence). The
full design, state diagram, decisions and failure analysis are in
[`SUBMISSION.md`](SUBMISSION.md).

## Quick start
```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Terminal 1: provider simulator
cd assignment-b-workflow && python -m mock_telephony

# Terminal 2: dispatcher
cd solution && python -m dispatcher --db dispatcher.db --out final_state.csv
python tools/compare.py final_state.csv     # diff against the provider's view
pytest                                      # unit tests
tools/chaos_run.sh 10                       # random kill -9 + restart (bash)
tools/chaos_run.sh 10 run2 2                # same, with two dispatchers sharing one database
```

## Project structure
```
solution/
  dispatcher/
    rules.py       scheduling rules: windows, retry timing, lead transitions, selection
    store.py       SQLite state machine and the at-most-once guarantee
    service.py     scheduler loop, crash and lost-webhook recovery, webhook endpoint
    provider.py    provider API client and simulated clock
    config.py      campaign and lead loading
  tests/           unit tests (fake clock, fake provider)
  tools/           end-to-end comparison and kill -9 chaos script
assignment-b-workflow/   provider simulator (mock_telephony) and campaign fixtures
SUBMISSION.md            design, decisions, failure modes, results
```

## Author
Sehajdeep Kaur
