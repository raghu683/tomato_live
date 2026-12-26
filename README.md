# Tomato Live — Order Dispatch & Live Tracking Backend

High-concurrency food delivery dispatch, real-time rider location tracking, signed payment webhook processing, and grounded AI support backend built with **FastAPI**, **PostgreSQL 16**, and **Redis 7**.

---

## Architecture

```mermaid
flowchart LR
    C[Customer / App] -->|POST /api/orders + Idempotency-Key| API[FastAPI Order & Realtime API]
    R[Restaurant] -->|POST /api/orders/:id/status| API
    P[Payment Provider] -->|HMAC-SHA256 Webhook| API
    D[Rider App] -->|GPS Ping every 5s| API
    D -->|GET offers / POST accept| API
    C -->|SSE GET /api/orders/:id/track| API

    API -->|ACID Transactions & Constraints| PG[(PostgreSQL 16)]
    API -->|GEOADD / Heartbeat / Rate Limit| RD[(Redis 7)]
    API -->|RPUSH dispatch:queue| RD
    API -->|PUBLISH order:track:*| RD

    W[Async Dispatch Worker + Reaper] -->|BLPOP dispatch:queue| RD
    W -->|GEOSEARCH nearest online| RD
    W -->|Create offer / Expire 30s timeout| PG
    W -->|Sweep silent >60s riders| RD
```

### Core design principles
- **Never dispatches inside an HTTP request:** Transitioning an order to `READY` pushes its ID onto Redis `dispatch:queue`. An async `DispatchWorker` consumes the queue, queries Redis GEO, applies surge-aware radius + batching logic, and creates offers asynchronously.
- **Database-enforced invariants (defense in depth):**
  - `order_assignments` table has `UNIQUE (order_id)` — double assignment is physically impossible.
  - `riders` table has `CHECK (active_orders >= 0 AND active_orders <= capacity)` — exceeding rider capacity is physically impossible.
  - `dispatch_offers` has a partial unique index `uq_active_pending_offer_per_order ON dispatch_offers (order_id) WHERE status = 'PENDING'` — concurrent workers can never create duplicate pending offers.
  - `idempotency_keys` has `UNIQUE (actor_id, key)` — duplicate `POST /api/orders` calls return the exact original order.
  - `payment_events` has `UNIQUE (event_id)` — replayed or concurrent webhook deliveries execute once.
- **Zero-Postgres hot path for 5-second GPS pings:** Rider pings execute a single pipelined Redis write (`GEOADD` + `ZADD` heartbeat + `HSET` metadata). Only active riders carrying an order look up active orders to broadcast recomputed ETAs over Redis Pub/Sub → SSE.

---

## Quick Start

### Option 1: Docker Compose (recommended — decoupled API + worker)

```bash
cp .env.example .env
docker compose up --build
```

Services started:
- **API & SSE gateway:** `http://localhost:8000`
- **OpenAPI docs:** `http://localhost:8000/docs`
- **Health check:** `http://localhost:8000/health`
- **Async dispatch worker:** dedicated container consuming `dispatch:queue`
- **PostgreSQL 16** (`5432`) & **Redis 7** (`6379`)

### Option 2: Single deployable (embedded async worker)

Set `RUN_EMBEDDED_WORKER=true` (the default in `app/core/config.py`) when deploying to Render, Fly.io, Railway, or a single container. The queue-driven worker starts inside FastAPI lifespan while still remaining strictly decoupled from HTTP handlers via Redis `dispatch:queue`.

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

---

## Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_live` | PostgreSQL connection string |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection string |
| `SECRET_KEY` | dev secret | JWT signing secret (`HS256`) |
| `ENABLE_EVAL_HOOKS` | `true` | Enables `POST /api/eval/actors` test hook (`404` when `false`) |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 webhook verification secret |
| `PAYMENT_WEBHOOK_TOLERANCE_SECONDS` | `300` | Replay window tolerance (seconds) |
| `RUN_EMBEDDED_WORKER` | `true` | Run queue worker inside API process (`false` in Docker Compose) |
| `DISPATCH_OFFER_TTL_SECONDS` | `30` | Offer acceptance timeout before moving to next rider |
| `RIDER_OFFLINE_AFTER_SECONDS` | `60` | Silence window before a rider goes offline |
| `DISPATCH_SEARCH_RADIUS_KM` | `5.0` | Normal nearest-rider search radius |
| `DISPATCH_SURGE_RADIUS_KM` | `8.0` | Expanded radius when zone surge multiplier `>= 1.5x` |
| `BATCH_PICKUP_RADIUS_KM` / `BATCH_MAX_DETOUR_KM` | `1.5` / `2.5` | Route batching compatibility thresholds |
| `RATE_LIMIT_ENABLED` | `true` | Enables Redis sliding-window rate limiting |
| `OPENAI_API_KEY` / `GEMINI_API_KEY` | empty | Optional LLM synthesis over tool calls (deterministic grounded fallback when unset) |

---

## API Contract & Test Hooks

### Exact Automated Test Hooks
1. **Provision actors:** `POST /api/eval/actors` (gated by `ENABLE_EVAL_HOOKS=true`)
   ```json
   // Request
   {"riders": 10, "restaurants": 2, "customers": 5, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}
   // Response
   {"riders": [{"id": "...", "token": "...", "capacity": 2}], "restaurants": [{"id": "...", "token": "..."}], "customers": [{"id": "...", "token": "..."}]}
   ```
2. **Active offers for rider:** `GET /api/riders/:id/offers`
   Returns `{"offers": [{"offer_id": "...", "order_id": "...", "status": "PENDING", "attempt": 1, "distance_km": 0.4, "surge_multiplier": 1.0, "is_batched": false, "expires_at": "..."}]}`.
3. **Signed payment webhook:** `POST /api/payments/webhook`
   - Body: `{"id": "evt_123", "type": "payment.succeeded", "data": {"order_id": "<uuid>", "amount": 25.0}}`
   - Header: `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`
   - Secret: `whsec_aiopen_r2_test`

### Core Endpoints
| Method & Path | Role | Description |
|---|---|---|
| `POST /api/auth/register` | public | Register `customer`, `restaurant`, `rider`, or `admin` |
| `POST /api/auth/login` | public | Obtain JWT access token |
| `GET /api/auth/me` | authenticated | Inspect current actor claims |
| `POST /api/orders` | customer / admin | Idempotent order creation (`Idempotency-Key` header required) |
| `GET /api/orders/:id` | owner / rest / rider / admin | Order JSON (`id`, `status`, `total`, `eta_seconds`, `rider_location`, history) |
| `POST /api/orders/:id/status` | role-scoped | Legal state transition (`PLACED` → `ACCEPTED` → `READY` → `PICKED_UP` → `DELIVERED`, plus cancellation rules) |
| `GET /api/orders/:id/track` | owner / rest / rider / admin | **SSE** live tracking stream (`Bearer` header or `?token=<jwt>`) |
| `POST /api/riders/:id/location` | rider / admin | High-frequency GPS ping stored in Redis GEO + heartbeat |
| `GET /api/riders/:id/offers` | rider / admin | List active non-expired offers |
| `POST /api/riders/:id/offers/:offerId/accept` | rider / admin | Atomic offer acceptance (30s TTL) |
| `POST /api/riders/:id/offers/:offerId/reject` | rider / admin | Reject offer & immediately redispatch |
| `POST /api/support/ask` | authenticated | Grounded AI support via tool calls + delay classifier |
| `GET /api/ops/delays` | admin | Classified delay reasons across all active orders |
| `GET /api/ops/surge?lat=&lng=` | public/ops | Real-time zone surge multiplier & demand/supply ratio |
| `GET /docs` | public | Interactive OpenAPI (Swagger) documentation |

### Consistent Error Format
Every error (`400`, `401`, `403`, `404`, `409`, `422`, `429`, `500`) uses:
```json
{
  "error": {
    "code": "INVALID_STATE_TRANSITION",
    "message": "Cannot transition order from PLACED to READY",
    "details": {},
    "request_id": "a1b2c3d4..."
  }
}
```

### Order State Machine
```
PLACED ──(payment.succeeded)──► ACCEPTED ──► READY ──► PICKED_UP ──► DELIVERED
   │                               │           │
   └────────► CANCELLED ◄──────────┴───────────┘ (restaurant/admin on READY)
```
- `PLACED → ACCEPTED` is rejected with `409 PAYMENT_REQUIRED` until a valid signed `payment.succeeded` webhook has been processed.
- `ACCEPTED → READY` pushes the order onto Redis `dispatch:queue` (never executes dispatch inline).
- `DELIVERED` and `CANCELLED` are terminal states and release the assigned rider's capacity atomically.

---

## Bonus Features Implemented
1. **Route-Aware Order Batching:** When a rider has `active_orders == 1` and `capacity >= 2`, dispatch checks `is_batch_compatible()` (pickup radius ≤ 1.5 km and detour ≤ 2.5 km) and groups compatible orders under a shared `batch_group_id`.
2. **Surge-Aware Assignment:** Tracks zone-level ready demand vs. online rider supply in Redis. Multipliers scale from `1.0x` to `2.0x`; during surge (`>= 1.5x`), search radius expands automatically and multi-capacity/batchable riders are prioritized.
3. **Redis Sliding-Window Rate Limiting:** Atomic Lua-script sliding-window middleware returning `429 RATE_LIMITED` with `Retry-After`, `X-RateLimit-Limit`, and `X-RateLimit-Remaining` headers.

---

## Testing & Load Simulator

### Run the full pytest suite (real Postgres + Redis)
```bash
pytest -v
```
Includes:
- Auth, RBAC, consistent error format, OpenAPI & eval hook contracts
- Order state machine, payment gate, cancellation rules, concurrent idempotency
- Payment webhook HMAC verification, forged/tampered rejection, replay protection, concurrent duplicate delivery
- Redis GEO nearest-rider queries, 60s offline detection & sweeper, ETA updates, Pub/Sub tracking events
- **Dispatch concurrency races:** 15 concurrent accepts on one offer, 12 concurrent workers creating offers for one order, rider capacity enforcement under parallel accepts, post-timeout offer rejection + redispatch
- Grounded AI support tool calls & delay classification
- Bonus tests: route batching, surge multiplier, rate limiting `429`

### Run the 100-rider / 200–300-order simulator (`scripts/simulate.py`)
```bash
python scripts/simulate.py --url http://127.0.0.1:8000 --riders 100 --orders 200 --duration 15
# Evaluator-scale run:
python scripts/simulate.py --url http://127.0.0.1:8000 --riders 100 --orders 300 --duration 120
```

---

## Walkthrough Notes

### 1. How do you prevent double assignment and over-capacity under concurrency?
Three independent layers protect the invariant:
1. **Strict deadlock-free pessimistic locking** inside `accept_offer`: locks are always acquired in global order `orders` → `riders` → `dispatch_offers` using `SELECT ... FOR UPDATE`.
2. **PostgreSQL hard constraints:** `order_assignments` enforces `UNIQUE(order_id)`, `riders` enforces `CHECK(active_orders >= 0 AND active_orders <= capacity)`, and `dispatch_offers` has a partial unique index `WHERE status = 'PENDING'` so concurrent workers never send two active offers for one order.
3. **Redis queue + `SKIP LOCKED` reaper:** The worker and timeout reaper both coordinate through Postgres row locks (`SKIP LOCKED`), so scaling to multiple worker replicas stays race-free.

### 2. What happens when a rider accepts after the 30-second timeout?
`accept_offer` compares `offer.expires_at` against **PostgreSQL's `now()`** (eliminating app-server clock skew). If `offer.expires_at <= db_now`:
- The offer is atomically marked `EXPIRED` with `responded_at = db_now`.
- If the order is still `READY` and unassigned, a redispatch job is pushed to `dispatch:queue` so the worker immediately offers it to the next nearest eligible rider (excluding previously offered riders).
- The late rider receives `409 Conflict` with error code `OFFER_EXPIRED`.
- Independently, the background reaper sweeps overdue offers every second with `FOR UPDATE SKIP LOCKED` so unassigned orders never stall even if the timed-out rider never clicks accept.

### 3. How do rider location writes scale to 50,000+ orders/day (and thousands of riders pinging every 5s)?
- At 2,000 concurrent riders pinging every 5 seconds = **400 writes/sec** (~34.5M pings/day).
- Every `POST /api/riders/:id/location` executes a **single pipelined Redis command batch** (`GEOADD` + `ZADD` heartbeat + `HSET` metadata with TTL) — O(log N) in memory, zero Postgres writes on the hot path.
- Idle riders trigger **0 database reads** on pings; only riders whose cached `active_orders > 0` query their 1–2 active orders to recompute ETA and publish to `order:track:<id>` via Redis Pub/Sub.
- To scale horizontally past a single city / 100k+ riders: shard `riders:geo` and `riders:heartbeat` by city/geohash cell, batch-flush sampled history to TimescaleDB/ClickHouse asynchronously for analytics, and run stateless API/SSE replicas behind Redis Pub/Sub (or Kafka/NATS if fan-out exceeds millions of concurrent listeners).
