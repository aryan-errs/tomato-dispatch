# Tomato dispatch backend: plan

Started 2026-12-23. The brief is in `BRIEF.md`; this file is how we build it.

## Stack
- **Go 1.27**, `chi` router, `pgx` (Postgres), `go-redis`, `golang-jwt`. One binary, one deployable.
- **Postgres** is the source of truth: orders, offers, assignments, payments, idempotency keys, the event timeline.
- **Redis** holds the fast, throwaway state: rider locations (GEO), last-seen times, the dispatch job queue (Streams), and realtime fan-out (pub/sub).
- **Claude API** (official Go SDK) for AI support, with tool calls into our own data.

## Modules
```
cmd/server            main: runs the API and the background workers (goroutines) in one process
internal/config       env config
internal/platform     Postgres pool + migrations, Redis client
internal/httpx        JSON helpers, the one error format, validation
internal/auth         JWT issue/verify, role middleware
internal/orders       order API, state machine, idempotency
internal/riders       location ingestion, GEO store, offline sweeper
internal/dispatch     queue consumer, offer/accept/expire logic
internal/payments     webhook verification and processing
internal/tracking     SSE gateway, ETA
internal/support      AI support (tool calls) + delay classification
internal/eval         /api/eval/actors test hook (only when EVAL_ENABLED=true)
internal/docs         openapi.yaml + /docs page
migrations            SQL migrations, embedded in the binary
cmd/sim               simulator: moving riders, orders through the whole flow, invariant checks (G2)
```

## Order lifecycle (M2)
```
PLACED ──(payment succeeded)──► paid
PLACED ──restaurant accepts (only if paid)──► ACCEPTED ──restaurant──► READY ──► dispatch
READY ──assigned rider──► PICKED_UP ──rider──► DELIVERED
```
| From | To | Who |
|------|----|-----|
| PLACED | ACCEPTED | restaurant (that restaurant), only when `payment_status = PAID` |
| ACCEPTED | READY | restaurant |
| READY | PICKED_UP | the assigned rider |
| PICKED_UP | DELIVERED | the assigned rider |
| PLACED, ACCEPTED | CANCELLED | customer (own order) |
| PLACED, ACCEPTED, READY | CANCELLED | restaurant |
| PLACED … PICKED_UP | CANCELLED | admin |

- Every transition is one `UPDATE … WHERE id = $1 AND status = $expected`: if 0 rows change, someone else moved it first → `409 ILLEGAL_TRANSITION`. Each transition writes a row to `order_events` (the timeline AI support reads).
- Cancelling a READY order cancels its open offer; cancelling or delivering an assigned order frees the rider's capacity.
- Lock order is always order row → offers → rider, in both status changes and dispatch, so the two can't deadlock.
- **Idempotent creation:** `Idempotency-Key` is required. Stored in `idempotency_keys (customer_id, key)` with a hash of the request body, in the same transaction as the order. Same key + same body → the original order, same 201 as the first time plus `Idempotent-Replayed: true` (Stripe-style: a retry sees the response it missed). Concurrent retries: the second insert into `idempotency_keys` waits for the first commit, then `ON CONFLICT DO NOTHING` rolls back its duplicate order. Same key + different body → `422 IDEMPOTENCY_KEY_REUSED`.

## Rider locations (M3)
- A ping does `GEOADD riders:geo` + `ZADD riders:seen <unix>` in one pipeline. No Postgres write per ping.
- Nearest-rider query: `GEOSEARCH riders:geo FROMLONLAT … BYRADIUS r ASC`, then drop anyone whose last-seen is over 60 s old.
- A sweeper every 5 s removes riders silent for 60 s from the GEO set (`ZRANGEBYSCORE riders:seen -inf now-60`) and marks them offline.
- Location pings also publish to the tracking channel of that rider's active orders.
- **How writes scale:** each ping is O(log N) in memory, pipelined, no disk-bound database involved. 100 riders every 5 s is 20 writes/s; 10,000 riders is 2,000/s, still easy for one Redis. Beyond that, shard the GEO key by city zone. Location history, if needed, is sampled to Postgres in batches, not per ping.

## Dispatch (M4): the core
1. An order becomes READY → job pushed to the Redis Stream `dispatch:jobs`. Never done inside the HTTP request.
2. Workers (consumer group, several goroutines, can run on several instances) take a job and:
   - find riders nearby (radius steps 2 km → 5 km → 8 km), skipping riders who already got an offer for this order;
   - in **one Postgres transaction**: lock the order row; check it's still READY, unassigned and has no open offer; lock the candidate rider's row with `FOR UPDATE SKIP LOCKED`; check `active_load + open offers < capacity`; insert the offer (`expires_at = now() + 30 s`).
3. The rider sees it in `GET /api/riders/:id/offers` and accepts within 30 s.
4. **Accept**, one transaction:
   - `UPDATE dispatch_offers SET status='ACCEPTED' WHERE id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at > now()`
   - `UPDATE riders SET active_load = active_load + 1 WHERE id=$2 AND active_load < capacity`
   - `UPDATE orders SET rider_id=$2 WHERE id=$3 AND rider_id IS NULL AND status='READY'`
   - any step changing 0 rows → roll back and return 409.
5. An expiry sweeper (every 1 s, `FOR UPDATE SKIP LOCKED`) marks overdue PENDING offers EXPIRED and re-queues the order for the next rider.
6. A reconciler (every 10 s) re-queues READY orders with no rider and no open offer, so a lost job can never strand an order.

### A bug the race tests caught (good walkthrough story)
The first version checked "does this order already have an open offer?" as a subquery inside `SELECT … FROM orders … FOR UPDATE`. Under READ COMMITTED that subquery reads the snapshot taken *before* the lock wait, so a worker that queued behind another missed the offer it had just committed. The partial unique index refused the duplicate (so no double offer ever existed), but the worker errored. Fix: take the lock, then check in a separate statement (fresh snapshot). Same fix for the rider's open-offer count.

### How double assignment is prevented (walkthrough answer)
Correctness lives in Postgres, not in application timing, so it holds across goroutines and instances:
- partial unique index: at most one PENDING offer per order;
- partial unique index: at most one ACCEPTED offer per order;
- `orders.rider_id` is only set `WHERE rider_id IS NULL`;
- `CHECK (active_load <= capacity)` on riders, plus the conditional increment; even a bug in our code can't push a rider over capacity.
The queue is at-least-once; that's fine because every handler re-checks state in the transaction.

### A rider accepts after the timeout (walkthrough answer)
The accept `UPDATE` requires `status='PENDING' AND expires_at > now()` using the database clock. After 30 s it matches 0 rows → `409 OFFER_EXPIRED`, whether or not the sweeper has run yet. The order is never given to two riders, because the next offer can only be created once this one is no longer PENDING.

## Live tracking (M5)
- `GET /api/orders/:id/track` is SSE. The token can come in the `Authorization` header or `?token=` (browsers' EventSource can't set headers). Only the order's customer (or admin/its restaurant/rider) can subscribe.
- Events: `snapshot` on connect, then `status`, `location` and `eta`. Heartbeat comment every 15 s.
- Fan-out through Redis pub/sub `order:<id>`, so it works with several instances.
- **ETA:** remaining route = rider → restaurant → customer before pickup, rider → customer after. Haversine distance × 1.3 road factor ÷ an average city speed (20 km/h), plus prep time left if not READY. Recomputed on every ping.

## Payments (M6)
- `X-Signature: t=<unix>,v1=<hex>`; compute HMAC-SHA256(secret, `"<t>.<raw body>"`) and compare in constant time.
- Bad or missing signature → `401 INVALID_SIGNATURE`; timestamp more than 5 minutes off (checked after the signature) → `401 SIGNATURE_EXPIRED`.
- Replays: `payment_events.event_id` is claimed with `INSERT … ON CONFLICT DO NOTHING` in the same transaction that marks the order paid. A repeated event id → `409 DUPLICATE_EVENT`, nothing done twice (the brief scores "replayed rejected"; a real provider would get 200 here).
- `payment.succeeded` marks the order PAID only if `amount` equals the order total exactly (compared as numeric, never float) → else `422 AMOUNT_MISMATCH`, and the rollback frees the event id. Unknown order → 404. Other event types are recorded and ignored. Only paid orders can be ACCEPTED by the restaurant.

## AI support (M7)
- `POST /api/support/ask` (customer, own orders): Claude gets tools `get_order`, `get_order_timeline`, `get_rider_eta`, all reading our real data. The system prompt says: answer only from tool results; if a fact isn't there, say so.
- **Delay classification for ops** is computed from timestamps first, deterministically (`PAYMENT_PENDING`, `RESTAURANT_SLOW_TO_ACCEPT`, `KITCHEN_SLOW`, `NO_RIDER_AVAILABLE`, `RIDER_SLOW_TO_PICKUP`, `RIDER_DELAYED_IN_TRANSIT`), then given to Claude as a fact to explain. `GET /api/admin/delays` lists delayed orders and their reasons.
- If the model isn't configured, the endpoint falls back to a templated answer built from the same data, so it still never invents a status.

## API conventions (M1)
- JWT (HS256) with `sub` and `role`. Role checks per route, plus ownership checks (a customer only sees their own orders).
- One error format everywhere: `{"error": {"code": "ILLEGAL_TRANSITION", "message": "…", "details": {…}}}`.
- OpenAPI 3.1 at `/docs` (spec at `/docs/openapi.yaml`).

## Test hooks (must match the brief exactly)
- `POST /api/eval/actors` (enabled with `EVAL_ENABLED=true`).
- `GET /api/riders/:id/offers` → `{"offers": [{"offer_id", "order_id"}]}`.
- Webhook secret from `PAYMENT_WEBHOOK_SECRET` (`whsec_aiopen_r2_test` on the deployment).

## Milestones
| # | Work | Covers |
|---|------|--------|
| 0 | Setup: skeleton, config, Postgres + migrations, Redis, error format, health, docs page | — |
| 1 | Auth + roles, eval actors hook | M1 |
| 2 | Orders: create (idempotent), get, state machine, events | M2 |
| 3 | Payment webhook | M6 |
| 4 | Rider location ingestion + offline sweeper | M3 |
| 5 | Dispatch: queue, offers, accept, expiry, reconciler | M4 |
| 6 | Integration tests for dispatch races | G1 |
| 7 | SSE tracking + ETA | M5 |
| 8 | Simulator: 200 orders, 100 moving riders; run the 300-orders-in-2-minutes test | G2 |
| 9 | AI support + delay classification | M7 |
| 10 | Deploy, README, OpenAPI complete | Engineering |
| 11 | Bonus: rate limiting → batching → surge | Bonus |

## Load test result (local, 2026-12-24)
`make sim`: 100 riders (capacity 2), 300 orders placed over 2 minutes, riders at 15× speed.
All 300 assigned and 295 delivered within the drain window; ready → accepted p50 550 ms, p95 990 ms
(dominated by the simulated riders polling offers once a second). Zero orders with two accepted offers,
zero load mismatches, all 300 idempotent replays returned the original order, all 300 webhook replays got 409, no server errors.

## Load test result (Render free plan, 2026-12-24)
Same scenario against https://tomato-dispatch-l0un.onrender.com from India: all 300 assigned and delivered, p50 820 ms,
p95 1.48 s, zero violations. A first run started right after a 50-rider run showed p95 ~30 s: leftover riders still
counted as online (60 s rule) got offers nobody accepted, which expired after 30 s and moved on. Correct behaviour, test artifact.

## Open decisions
- **Deployment host:** needs Postgres + Redis + a long-running process (SSE, workers). Options: Railway, Render, Fly.io.
- **Model for AI support:** default `claude-opus-5-5`; `claude-haiku-5-5` is far cheaper if quality holds on our test questions.
- **Public GitHub repo:** required by the brief; create it when you're ready.
