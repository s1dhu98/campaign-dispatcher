# AI Usage Disclosure

## Tools used
Claude (Anthropic).

## What I used them for
I worked with Claude as a pair programmer throughout:
- Understanding the mock provider's behaviour: when a 504 means the call was placed, how
  webhooks are duplicated or lost, and how `/admin/leads` derives the expected final state.
- Shaping the design: persist the intent before every HTTP call, a deterministic `request_id`
  per attempt slot, and a reconcile step for uncertain calls.
- Writing the implementation in `solution/dispatcher/`, the test suite and the testing scripts.
- Running the end-to-end and `kill -9` test runs and drafting the write-up.

## What I wrote or decided myself
- Chose Assignment B, to focus on durability, idempotency and failure handling.
- Directed the work, reviewed the design, results and write-up, and refined the code comments
  and documentation.

## Where the AI was wrong or unhelpful
The first version of the chaos script started the dispatcher through a bash function in the
background, so `kill -9 $!` killed only the wrapper shell while Python kept running. Several
dispatchers ended up sharing one database, and the provider recorded
`concurrent_dial_same_phone` and `max_attempts_exceeded` violations. Tracing a violation's
`call_sid` through the database and logs showed one `request_id` being handled by several
processes. The fix was to `exec` Python in the script, plus a guard so a second dispatcher exits
if the webhook port is taken. Every run since has had zero violations.

## How I verified AI-generated code
- 50 unit tests using a fake clock and a fake provider.
- Full runs against the mock: one clean run and two runs with 8 and 14 random `kill -9`s (one
  with doubled failure injection). All had zero violations and matched `/admin/leads` exactly.
