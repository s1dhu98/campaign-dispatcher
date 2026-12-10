# AI Usage Disclosure

## Tools used
Claude (Anthropic).

## What I used them for
I used Claude as a pair programmer, the way I would on the job:
- Exploring the mock provider's behaviour: when a 504 means the call was placed, how webhooks
  are duplicated or lost, and how `/admin/leads` derives the expected final state.
- Talking through design options before settling on persisting intent before every HTTP call,
  a deterministic `request_id` per attempt slot, and a reconcile step for uncertain calls.
- Speeding up implementation: generating code, tests and test scripts, which I reviewed and
  iterated on until every run was clean.
- Running the end-to-end and `kill -9` test runs and tightening the write-up.

## What I wrote or decided myself
- Chose Assignment B, to focus on durability, idempotency and failure handling.
- Set the direction and priorities: what to build, which stretch goal to take on (running
  several dispatchers on one database), and what to cut from the repo.
- Reviewed the design and results, pushed for fixes when runs showed problems (for example the
  late callback near window close), and shaped the code comments, documentation and history.

## Where the AI was wrong or unhelpful
The first version of the chaos script started the dispatcher through a bash function in the
background, so `kill -9 $!` killed only the wrapper shell while Python kept running. Several
dispatchers ended up sharing one database, and the provider recorded
`concurrent_dial_same_phone` and `max_attempts_exceeded` violations. Tracing a violation's
`call_sid` through the database and logs showed one `request_id` being handled by several
processes. The fix was to `exec` Python in the script, plus a guard so a second dispatcher exits
if the webhook port is taken. Every run since has had zero violations.

## How I verified AI-generated code
- 53 unit tests using a fake clock and a fake provider.
- Full runs against the mock on several seeds, including runs with 8, 10 and 14 random
  `kill -9`s, doubled failure injection, and two dispatchers sharing one database. All had zero
  violations and matched `/admin/leads` exactly.
