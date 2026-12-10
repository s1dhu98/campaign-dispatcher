# Submission

## Candidate
- **Name:** Sehajdeep Kaur
- **Assignment chosen:** B (Workflow)
- **Time spent (honest estimate):** ~1.5h

## How to run
```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Terminal 1: mock provider
cd assignment-b-workflow && python -m mock_telephony

# Terminal 2: dispatcher (exits after writing final_state.csv)
cd solution && python -m dispatcher --db dispatcher.db --out final_state.csv

# Compare against the provider, run the tests, run the kill -9 test
python tools/compare.py final_state.csv
pytest
tools/chaos_run.sh 10              # bash; needs the mock running
```
The dispatcher can be killed at any point and restarted with the same command; it resumes from
`dispatcher.db`. Use a fresh database for each fresh mock run.

## Design

### Overview
A single Python process runs one asyncio event loop with two parts:
- a **scheduler** that ticks every 20 ms (~12 simulated seconds), reconciles anything
  uncertain, then dials whatever is due, and
- a **webhook receiver** (FastAPI) that verifies the HMAC signature and records call results.

Both share one SQLite database (WAL, `synchronous=FULL`). The business rules live in
`rules.py` as pure functions that take the current time as an argument, so they are tested
with fixed times instead of the mock.

**Why not Temporal:** the core problem is answering "was this attempt placed?" safely, and the
provider's idempotent `request_id` already supports that. A database row per attempt plus a
reconcile step solves it with very little machinery. Temporal would add durable timers, but
activities can still run more than once, so a stable `request_id` would be needed anyway.

### Data model
| Table | Purpose |
|---|---|
| `leads` | One row per lead: `state`, why it is waiting (`fresh` / `retry` / `callback`) and when it is next due |
| `calls` | One row per **attempt slot**, keyed by `request_id`, with the call's state and result |
| `dnd_phones` | Numbers that opted out; global across campaigns (R8) |
| `webhooks` | Append-only log of every verified result received |

Attempts are derived (calls in `active` or `ended`) rather than stored as a counter, so a
duplicate webhook or a late 201 cannot be counted twice.

### At-most-once dialling
Each attempt has a deterministic id: `request_id = "<campaign_id>:<lead_id>:<attempt_no>"`.

1. Insert the call as `dialing` and **commit**.
2. `POST /v1/calls` with that `request_id`.
3. 201/200 → `active`; 503 → `not_placed`; 504, timeout or connection error → look it up with
   `GET /v1/calls?request_id=…` (found → `active`, 404 → `not_placed`).

A crash at any point leaves the row as `dialing`. On restart it is resolved by `request_id`,
and any retry reuses the **same** id. Because the provider creates at most one call per id, an
attempt can never be placed twice, and attempt N+1 is not started until attempt N has ended or
is known not to have been placed.

`dialing` and `active` calls count against the tenant limit (R2) and block the phone (R3). An
uncertain call is always treated as busy: this can cost a little throughput, never a rule. A
phone also stays blocked until its last result is known, so a `dnd` is always seen before that
number could be dialled again.

### Lead lifecycle
```mermaid
stateDiagram-v2
    [*] --> pending: loaded from CSV
    pending --> dialing: due, window open, tenant slot free, phone free
    dialing --> pending: 503, or 504 resolved as not placed
    dialing --> active: 201 / 200 / found by request_id
    dialing --> ended: webhook arrives before the 201
    active --> ended: webhook, or poll after 7 sim min
    ended --> completed: interested / not_interested / wrong_number / dnd
    ended --> exhausted: max attempts used
    ended --> dnd_blocked: phone opted out elsewhere
    ended --> pending: callback_requested (due at callback_at), no_answer / busy (+60 min), failed (+15 min)
    pending --> dnd_blocked: same phone answered dnd in another campaign
    completed --> [*]
    exhausted --> [*]
    dnd_blocked --> [*]
```
The transition after a call ends is one function, `decide_after_call` in `rules.py`, which
applies the precedence completed > exhausted > dnd_blocked.

### Running several dispatchers (stretch goal)
Any number of dispatchers can share one database, each with its own webhook port
(`--port 8200`, `--port 8201`, …):
- **Atomic claims.** Before dialling, a dispatcher re-checks the lead, the phone, DND, the
  attempt count and the tenant's in-flight count *inside* the same write transaction that
  records the claim. Two dispatchers working from the same snapshot can't both win, so R2 and R3
  hold across processes.
- **Leases.** Each dispatcher heartbeats every 250 ms and owns the `dialing` calls it created.
  Others leave those alone while the owner is alive. If it misses heartbeats for 2 s (crash),
  any dispatcher resolves its calls by `request_id`, the same recovery as a restart.
- Results (webhooks and polls) are idempotent, so it doesn't matter which dispatcher gets them.

### Scheduling
On every tick, pending leads with attempts left and no call in flight are sorted by
**callback → retry → fresh** (R6), then by oldest due time. They are dialled in that order
while the tenant has free slots, skipping any that are not yet due, outside their window, on a
busy phone or on the DND list. A callback that falls due outside the window waits; since it
sorts first, it is dialled as soon as the window opens.

## Decisions & assumptions

| Decision | Why | Alternative considered |
|---|---|---|
| Deterministic `request_id` per attempt slot | Every retry of the same attempt uses the same id | Random UUID persisted before the POST |
| Unknown outcomes treated as busy until resolved | Never risks R2/R3 | Assume not placed: faster, but can double-dial |
| Timeouts and connection errors handled like a 504 | The request may have reached the provider | Treat like a 503 |
| Poll calls still active after 7 sim min | The longest possible call is ~6.5 min, so the webhook is late or lost | Poll every active call on a timer |
| Calls start right up to the window close, with no extra margin | The decision is always made inside the window and request latency is milliseconds. An early version stopped 60 s before close, which pushed a callback due at 20:29 to the next morning (871 min late). | A safety margin before close |
| No dialling before the window opens, despite the 120 s skew allowance | The grace exists for clock skew, not as a target | Dial early to cut callback lateness |
| On `dnd`, other pending leads with that phone finish immediately (exhausted if out of attempts, otherwise dnd_blocked) | R8 with R9 precedence; matches `/admin/leads` | Leave them pending (they would never finish) |
| Callback on the final attempt → exhausted | Max attempts take precedence | — |
| Shared-state rules re-checked inside the claim transaction | Makes several dispatchers safe without a coordinator | A leader that hands out work |
| Heartbeat lease (2 s) on in-flight dials | A crashed dispatcher's dials get resolved quickly, a live one's are never touched | Lock rows until the owner finishes (blocks forever on a crash) |
| Webhook port doubles as a per-port instance lock | Two processes on one port would steal each other's webhooks | — |
| SQLite with one connection on one event loop | Short transactions cannot interleave | Postgres, needed only to scale out |

## Failure modes considered

| Scenario | Handling |
|---|---|
| Crash before the `dialing` row is committed | Nothing was sent; the lead is selected again |
| Crash after the commit, before or during the POST | Resolved by `request_id` on restart; redialled with the same id if not placed |
| Crash after the 201, before recording it | Same: found by `request_id` |
| 503 | Marked `not_placed`, not counted as an attempt, retried with the same id |
| 504 | Resolved by lookup; if the lookup fails, the call stays `dialing` and is retried |
| Duplicate webhook | Call already `ended`: no state change |
| Webhook before the 201 | Matched by `request_id`; the late 201 cannot move the call backwards |
| Lost webhook, or one sent while the dispatcher was down | Polled after 7 sim min |
| Invalid signature | Rejected with 401 |
| Dispatcher down for a while | Calls left active are polled immediately on restart; callbacks that fell due during downtime are late |
| Unexpected 4xx rejection | Logged, slot marked not placed, lead held back briefly (never observed) |
| Several dispatchers racing for the same lead, phone or tenant slot | Only one claim commits; the others skip it |
| One of several dispatchers crashes mid-dial | Its lease expires after 2 s and another dispatcher resolves the call by `request_id` |
| Second dispatcher started on a port already in use | Cannot bind; exits before dialling |

**Not handled:** dispatchers on different machines (SQLite is a single-host database; that
needs Postgres, see below); the provider restarting and forgetting calls; and, with a real carrier, a 404 shortly
after a 504 possibly meaning "not processed yet" (the mock accepts synchronously, so a 404 is
final here).

## Testing
`pytest` runs 53 tests in under a second, without the mock:
- **Rules:** window maths (regulatory clipping, inclusive start and exclusive end, weekends,
  UTC input, next opening across weekends), retry and callback timing, transition precedence,
  priority ordering, the shared tenant limit, one call per phone across campaigns, DND.
- **Store:** attempt slots, 503 not counting, duplicate webhooks, webhook before the 201,
  exhaustion, DND blocking, reopening the database after a crash, and claims racing between
  dispatchers (same lead, same phone, shared tenant cap).
- **Service** (fake provider and fake clock): signature checks, concurrency across ticks, 503
  retries with the same id, both kinds of 504, restart mid-dial without a second POST,
  lost-webhook recovery, immediate polling of calls left active by a crash, and leases (a live
  dispatcher's dials are left alone, a dead one's are resolved).

End-to-end testing uses `tools/chaos_run.sh` (random `kill -9` and restart) with
`tools/compare.py`. It is not part of `pytest` because it needs the mock and takes a few minutes.

## Results
Speed 600×, 200 leads; every run finished with all leads in a final state.

| Run | `kill -9` | Violations | Mismatches vs `/admin/leads` | Notes |
|---|---|---|---|---|
| Seed 7, no injected failures | 0 | 0 | 0 | 407 calls; callback lateness p50 0.1 / p90 0.3 min |
| Seed 1234, failures on | 8 | 0 | 0 | 14 ambiguous 504s, 15 lost webhooks recovered |
| Seed 99, failures ×2 | 14 | 0 | 0 | 37 ambiguous 504s, 27 lost webhooks, 82 duplicates |
| Seed 2024, failures on | 10 | 0 | 0 | Worst callback 20 min late (all downtime from the kills) |
| Seed 777, **two dispatchers** on one database | 10 | 0 | 0 | Work split 167 / 228 calls; 13 lost webhooks recovered |

`max_concurrency_seen` matched the limits exactly (4 and 3) in every run. In the 14-kill run,
the callback-lateness tail (p90 32.5 min) came from callbacks that fell due while the process
was down, not from scheduling.

Two things testing caught:
- An early chaos script killed only its wrapper shell, so several dispatchers ran on one
  database before claims were atomic, and the provider flagged `concurrent_dial_same_phone`.
  That led to the atomic claim and lease design above.
- A 60 s safety margin before window close pushed a callback due at 20:29 to the next morning
  (871 min late). The margin was removed: the decision is always made inside the window, and
  request latency is milliseconds. The same seed now has a worst case of 20 min.

## If I had another day
1. **Multiple machines:** the same claim and lease design on Postgres, using
   `SELECT … FOR UPDATE SKIP LOCKED` so workers don't queue on one database lock.
2. A CI integration test that runs the mock in-process on a random seed and asserts zero
   violations.
3. Metrics for 504s, lost webhooks and rejections (a basic `/status` endpoint exists).
4. At 1M leads/day across 50 tenants: shard work by tenant, index `leads(state, eligible_at)`
   so each tick reads only due leads, and queue webhooks before applying them.
