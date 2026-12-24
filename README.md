# Tomato dispatch

Backend for a food-delivery platform: idempotent orders, signed payment webhooks, rider location ingestion,
race-safe rider assignment, live tracking with ETA over SSE, and grounded AI support.

- **Live:** https://tomato-dispatch-l0un.onrender.com (docs at [/docs](https://tomato-dispatch-l0un.onrender.com/docs))
- **API docs:** `/docs` (OpenAPI 3.1, spec at `/docs/openapi.yaml`)
- **Health:** `GET /healthz` (checks Postgres and Redis)
- Design notes and build log: [PLAN.md](PLAN.md)

## Architecture

One Go binary, clear modules, background workers as goroutines. Run several instances behind a load balancer
and it still holds: every correctness guarantee lives in Postgres, every queue and fan-out in Redis.

```
                 ┌──────────────── HTTP (chi) ─────────────────┐
 customers ────► │ orders   payments   riders   tracking (SSE) │ ◄──── riders (pings every 5 s)
 restaurants     │ support (Claude tools)   admin   eval hook  │
                 └──────┬───────────────┬──────────────┬───────┘
                        │               │              │
                 Postgres (truth)   Redis Stream    Redis GEO + pub/sub
                 orders, offers,    dispatch:jobs   riders:geo, riders:seen,
                 payments, events        │          rider:{id}, order:{id}
                        ▲                ▼
                        └──── dispatch workers, offer expirer (1 s),
                              reconciler (2 s), offline sweeper (5 s)
```

| Module | Does |
|---|---|
| `internal/orders` | create (Idempotency-Key), get, status state machine, `order_events` timeline |
| `internal/payments` | webhook signature + timestamp check, once-only processing, marks orders PAID |
| `internal/riders` | location pings into Redis GEO, nearest-rider search, offline sweeper |
| `internal/dispatch` | stream consumers, offers, accept, expiry, reconciler |
| `internal/tracking` | SSE stream per order, ETA |
| `internal/support` | AI support tool loop, template fallback, delay classification |
| `internal/auth` | JWT (HS256) with roles customer / restaurant / rider / admin |
| `internal/eval` | `POST /api/eval/actors` test hook, only when `EVAL_ENABLED=true` |
| `cmd/sim` | load simulator |

## How the hard parts work

### Order lifecycle
`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus `CANCELLED`:

| To | From | Who |
|----|------|-----|
| ACCEPTED | PLACED | the order's restaurant, only once payment succeeded |
| READY | ACCEPTED | the order's restaurant (starts dispatch) |
| PICKED_UP | READY | the assigned rider |
| DELIVERED | PICKED_UP | the assigned rider |
| CANCELLED | PLACED, ACCEPTED | the customer |
| CANCELLED | PLACED, ACCEPTED, READY | the restaurant |
| CANCELLED | anything but DELIVERED | an admin |

Each change is `UPDATE … WHERE id = $1 AND status = $current`: of two racing requests one wins, the other gets
`409 ILLEGAL_TRANSITION`. Cancelling withdraws open offers; cancelling or delivering frees the rider's capacity.

**Idempotent creation:** the key is stored in `idempotency_keys (customer_id, key)` with a hash of the body, in the
same transaction as the order. A retry gets the original order (201, `Idempotent-Replayed: true`); concurrent retries
block on the key's unique index and roll back their duplicate. Same key with a different body is a 422.

### Dispatch, and how double assignment is prevented
1. READY → the order id goes on the Redis Stream `dispatch:jobs`, never handled inside the HTTP request.
2. A worker searches riders nearest the restaurant (`GEOSEARCH`, rings of 2 / 5 / 8 km), drops riders silent for 60 s,
   and in **one transaction**: locks the order row, checks it's still READY with no rider and no open offer, locks a
   candidate rider with `FOR UPDATE SKIP LOCKED`, checks `active_load + open offers < capacity`, inserts the offer
   (expires in 30 s).
3. Accept is one transaction of three conditional updates: offer `PENDING → ACCEPTED` only if unexpired, rider load +1
   only if under capacity, order takes the rider only if it has none. Any step changing nothing → roll back, 409.

The guarantees are in the database, so they hold across goroutines and instances:
- partial unique indexes: at most one PENDING and one ACCEPTED offer per order;
- `CHECK (active_load <= capacity)` on riders;
- every transaction that touches an order's offers or rider locks the order row first, so they serialize and can't deadlock.

**A rider who accepts after the timeout** gets `409 OFFER_EXPIRED`: the expiry is checked against the database clock
in the same statement that accepts, so it holds even before the expirer marks the offer EXPIRED. The expirer (every 1 s)
then re-queues the order, which goes to the next nearest rider (riders who let it lapse are skipped for 2 minutes).
A reconciler (every 2 s) re-queues any READY order with no rider and no open offer, so a lost job can't strand an order.

**Race tests** (`internal/dispatch/race_test.go`) run 8 workers offering the same 60 orders to 20 riders at once, every
rider accepting every offer twice concurrently, accepts racing the expirer, and accepts racing cancellations, then check
the invariants. They caught a real bug: a check inside a `SELECT … FOR UPDATE` reads the snapshot from before the lock
wait, so it missed an offer committed by the previous lock holder. The unique index stopped the duplicate; the checks
now run as separate statements after the lock.

### Rider locations, and how writes scale
A ping is one Redis `MULTI`: `GEOADD riders:geo` + `ZADD riders:seen <unix time>` + `PUBLISH rider:{id}` for live
trackers. Postgres is touched only when a rider comes back online. Each write is O(log N) in memory: 100 riders
every 5 s is 20 writes/s, 10,000 riders is 2,000/s, comfortable for one Redis. Beyond that, shard the GEO key by
city zone. A sweeper removes riders silent for 60 s atomically (a Lua script, so a ping landing mid-sweep isn't lost).

### Payments
`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` is verified over the raw body in constant
time; a timestamp more than 5 minutes off is rejected (`401`). The event id is claimed in the same transaction that
marks the order paid, so a replay (even 20 at once) is processed once and rejected with `409 DUPLICATE_EVENT`.
The amount must equal the order total exactly (numeric comparison, never float).

### Live tracking and ETA
`GET /api/orders/{id}/track` (SSE; `?token=` works for `EventSource`) sends a `snapshot`, then `status` and
`location` events, each with status, rider position and ETA. ETA = remaining prep + rider → restaurant +
restaurant → dropoff, at 20 km/h over 1.3× the straight line.

### AI support
`POST /api/support/ask` runs Claude (`claude-opus-5-5`) with three read-only tools over real data:
`list_recent_orders`, `get_order` (status, ETA, computed delay reasons) and `get_order_timeline`. Ownership is
enforced inside the tools, not by the prompt, and the prompt forbids stating anything the tools didn't return.
Delay causes (`NO_RIDER_AVAILABLE`, `KITCHEN_SLOW`, …) are computed from timestamps, never by the model, and also
power `GET /api/admin/delays` for ops. Each answer is returned with the authoritative order facts it is based on.
Without `ANTHROPIC_API_KEY`, or if the call fails, the answer comes from a template over the same facts.

## Run locally
Needs Go 1.27, Postgres and Redis.

```sh
cp .env.example .env        # then set JWT_SECRET (openssl rand -hex 32)
make db-create              # creates the tomato and tomato_test databases
make run                    # applies migrations, starts the API and workers on :8080
```

### Try it
```sh
B=http://localhost:8080
A=$(curl -s -X POST $B/api/eval/actors -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.97,"lng":77.59}}')
# Use the returned tokens: place an order with an Idempotency-Key, send a signed payment.succeeded webhook,
# accept + READY it as the restaurant, ping as riders, poll GET /api/riders/{id}/offers, accept, pick up, deliver.
```

## Deploy (Render, free plan)
`render.yaml` is a Blueprint: on render.com choose **New → Blueprint** and pick this repo. It creates the app (built
from the Dockerfile), a Postgres database and a Key Value (Redis) instance, all free and in one region, wires their
URLs in, and generates `JWT_SECRET`. Migrations run on startup. Free web services sleep after 15 idle minutes, so point a
free uptime monitor at `/healthz` every 5 minutes to keep the workers running. Add `ANTHROPIC_API_KEY` in the dashboard
to switch AI support from templates to Claude. Turn `EVAL_ENABLED` off once grading is done.

## Tests
```sh
make test-race    # unit + integration tests against tomato_test and a local Redis
make sim          # against a running server with EVAL_ENABLED=true
```
Integration tests skip (not fail) when Postgres or Redis isn't reachable. `TestAskClaudeLive` runs only with
`ANTHROPIC_API_KEY` set.

**Load test** (`make sim`, local): 100 riders (capacity 2), 300 orders placed over 2 minutes, riders at 15× speed.
All 300 assigned, ready → accepted p50 550 ms / p95 990 ms (mostly the simulated riders' 1 s offer polling),
zero double assignments, zero over-capacity riders, all idempotent and webhook replays handled, no server errors.

**Load test against the live deployment** (Render free plan: 0.1 CPU, 512 MB; driven from India, ~250 ms each way
to Oregon): 100 riders, 300 orders over 2 minutes. All 300 assigned and delivered, ready → accepted p50 820 ms /
p95 1.48 s, zero double assignments, zero over-capacity riders. The one slow order (31 s) was offered to an idle rider
left online from the previous run, whose offer expired and moved to the next rider, as designed.

## Configuration
| Variable | Default | |
|---|---|---|
| `DATABASE_URL` | `postgres://localhost:5432/tomato?sslmode=disable` | |
| `REDIS_URL` | `redis://localhost:6379/0` | |
| `JWT_SECRET` | (required) | at least 32 characters |
| `PAYMENT_WEBHOOK_SECRET` | (required) | `whsec_aiopen_r2_test` on the graded deployment |
| `EVAL_ENABLED` | `false` | mounts `POST /api/eval/actors` |
| `PORT` / `ADDR` | `8080` | |
| `OFFER_TTL` | `30s` | |
| `RIDER_OFFLINE_TTL` | `60s` | |
| `DISPATCH_WORKERS` | `8` | stream consumers per instance |
| `ANTHROPIC_API_KEY` | empty | empty → template answers |
| `ANTHROPIC_MODEL` | `claude-opus-5-5` | |

## Rate limiting (bonus)
Per authenticated user, fixed one-minute windows in Redis: 1,200 requests/min across the API, 20/min for AI support
(each call costs money). Over the limit → `429 RATE_LIMITED` with `Retry-After`. Never per IP, since a test harness
or an office NAT sends many users from one address. If Redis is down, requests are allowed. The full load test runs
with limits on and gets no 429s.

## Known shortcuts
- ETA uses straight-line distance and a fixed prep time, not a routing API or per-restaurant history.
- Order totals come from the client (there is no menu service); the payment must match that total exactly.
- One Redis connection per open SSE stream; a shared in-process fan-out would carry more concurrent trackers.
- The reconciler polls every 2 s rather than reacting the moment a rider frees up.
