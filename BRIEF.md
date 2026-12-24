# Brief (summary of the requirements)

Tomato does 50,000 orders a day in one city. When food is ready, the nearest free rider must be assigned within seconds. No order may go to two riders, no rider may take more than they can carry, and customers see the rider move live with an ETA. The API is what gets tested.

## Architecture
Order API, an async dispatch worker driven by a queue (never inside the HTTP request), rider location ingestion (pings every 5 s), realtime gateway (WebSocket or SSE). One deployable with clear modules is fine.

## Required contract
- `POST /api/orders` (with `Idempotency-Key` header)
- `POST /api/orders/:id/status`
- `POST /api/riders/:id/location`
- `POST /api/riders/:id/offers/:offerId/accept`
- `GET /api/orders/:id`
- `GET /api/orders/:id/track` (SSE) or a documented WebSocket channel
- OpenAPI docs at `/docs`

## Test hooks (keep exactly)
- `POST /api/eval/actors` with `{"riders": n, "restaurants": n, "customers": n, "near": {"lat", "lng"}, "rider_capacity": 2}` returns `{"riders": [{"id", "token", "capacity"}], "restaurants": [{"id", "token"}], "customers": [{"id", "token"}]}`. Enabled with an env flag.
- `GET /api/riders/:id/offers` returns `{"offers": [{"offer_id", "order_id"}]}`.
- `POST /api/payments/webhook`, body `{"id", "type": "payment.succeeded", "data": {"order_id", "amount"}}`, header `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Secret on the deployment: `whsec_aiopen_r2_test`.
- Order JSON includes `id`, `status` and `total`.
- GitHub repo must be public, created after the brief unlocks.

## Mandatory
- **M1** Auth and roles: customer, restaurant, rider, admin (JWT), input validation, one consistent error format.
- **M2** Order state machine: PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED, with cancellation rules. Idempotent order creation.
- **M3** Rider locations: high-frequency pings stored efficiently (Redis GEO, PostGIS or similar). Riders silent for 60 s go offline.
- **M4** Dispatch: when READY, offer to the nearest available rider in a radius. Accept within 30 s or it moves to the next rider. Never two riders per order, never more than capacity per rider.
- **M5** Live tracking: customers subscribe to their order, get rider location and status in real time, with an updating ETA.
- **M6** Payments: mock provider sends a signed webhook. Verify, process idempotently, only accept the order after payment succeeds.
- **M7** AI support: `POST /api/support/ask` answers "where is my order?" and "why is it late?" from real data through tool calls, never inventing a status. Also classify delay reasons for ops.

## Good to have
- **G1** Integration tests for dispatch races.
- **G2** Simulator: 200 orders and 100 moving riders.

## Bonus
Batching 2 orders on one route to one rider. Surge-aware assignment. Rate limiting.

## Scoring
| Area | Points |
|------|--------|
| API design and auth | 10 |
| State machine and idempotency | 15 |
| Location store | 10 |
| Dispatch under concurrency (100 riders, 300 orders in 2 minutes, zero double assignment) | 20 |
| Realtime tracking and ETA | 15 |
| Payment webhook (forged and replayed rejected) | 10 |
| AI support (grounded, no invented status) | 10 |
| Engineering (tests, deployment, docs) | 10 |
| Bonus | +30 |

Walkthrough questions: how double assignment is prevented, what happens when a rider accepts after the timeout, how location writes scale.
