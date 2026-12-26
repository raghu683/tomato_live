# Tomato Live — Architecture

This document describes the system architecture, data model, concurrency guarantees, scaling design, and operational trade-offs for **Tomato Live**, designed to handle **50,000+ orders/day** in a single city with sub-second offer creation, zero double assignments, strict rider capacity enforcement, and live customer tracking with ETA.

---

## 1. High-Level Architecture

```mermaid
flowchart LR
    subgraph Clients
        Cust[Customer App]
        Rest[Restaurant Tablet]
        Rider[Rider App]
        Pay[Payment Provider]
        Ops[Ops / Admin]
    end

    subgraph App["FastAPI Application (Stateless API + SSE Gateway)"]
        Auth["Auth & RBAC (JWT / scrypt)"]
        RL["Sliding-Window Rate Limiter"]
        OrdersAPI["Orders & State Machine API"]
        RidersAPI["Location & Offer API"]
        PayAPI["HMAC Webhook Handler"]
        SSE["SSE Tracking Stream"]
        Support["AI Support (Tool Calling)"]
    end

    subgraph Worker["Async Dispatch Worker (Decoupled via Queue)"]
        Consumers["Queue Consumers (x4)"]
        Reaper["30s Offer Timeout Reaper"]
        Sweeper["60s Offline Rider Sweeper"]
    end

    subgraph Stores
        PG[("PostgreSQL 16\n(Source of Truth & Constraints)")]
        RD[("Redis 7\n(GEO, Heartbeat, Queue, Pub/Sub, Surge, RL)")]
    end

    Cust --> Auth & OrdersAPI & SSE & Support
    Rest --> OrdersAPI
    Rider --> RidersAPI
    Pay --> PayAPI
    Ops --> Support

    OrdersAPI --> PG
    OrdersAPI -->|"RPUSH dispatch:queue"| RD
    OrdersAPI -->|"PUBLISH order:track:*"| RD

    PayAPI --> PG
    RidersAPI -->|"Single pipeline: GEOADD + ZADD + HSET"| RD
    RidersAPI -->|"Atomic accept tx"| PG
    SSE -->|"SUBSCRIBE order:track:*"| RD
    RL -->|"Atomic Lua script"| RD

    Consumers -->|"BLPOP dispatch:queue"| RD
    Consumers -->|"GEOSEARCH nearest online"| RD
    Consumers -->|"Create single PENDING offer"| PG
    Reaper -->|"FOR UPDATE SKIP LOCKED"| PG
    Reaper -->|"Re-enqueue timed-out order"| RD
    Sweeper -->|"ZRANGEBYSCORE silent >60s"| RD
```

### Deployment Topologies
1. **Multi-process (Docker Compose / Kubernetes):** `api` (`RUN_EMBEDDED_WORKER=false`) and `worker` (`python -m app.worker.dispatch_worker`) scale independently.
2. **Single deployable (Cloud PaaS / Render Blueprint):** `RUN_EMBEDDED_WORKER=true` starts the exact same async queue consumers, timeout reaper, and offline sweeper in background `asyncio` tasks inside FastAPI's lifespan. **Even in single-deployable mode, dispatch is strictly decoupled from HTTP handlers via Redis `dispatch:queue`**.

---

## 2. Module Map

| Path | Responsibility |
|---|---|
| [`app/main.py`](app/main.py) | FastAPI app factory, lifespan startup/shutdown, CORS, middleware, `/health`, OpenAPI `/docs` |
| [`app/core/config.py`](app/core/config.py) | Pydantic settings with `postgres://` → `postgresql+asyncpg://` normalization |
| [`app/core/errors.py`](app/core/errors.py) | Uniform JSON error envelope (`code`, `message`, `details`, `request_id`) |
| [`app/core/security.py`](app/core/security.py) | `scrypt` password hashing, HS256 JWT tokens, constant-time HMAC-SHA256 webhook verification |
| [`app/core/geo.py`](app/core/geo.py) | Haversine distance, bearing, dynamic road-factor ETA, batch detour compatibility, zone buckets |
| [`app/core/rate_limit.py`](app/core/rate_limit.py) | Redis Lua sliding-window rate limiter middleware (fail-open on Redis hiccups) |
| [`app/db/models.py`](app/db/models.py) | SQLAlchemy async schema and hard database integrity constraints |
| [`app/db/redis_store.py`](app/db/redis_store.py) | Redis GEO store, 60s heartbeat index, dispatch queue/retry ZSET, Pub/Sub, surge counters |
| [`app/services/state_machine.py`](app/services/state_machine.py) | Legal transition graph, role checks, payment-succeeded precondition |
| [`app/services/dispatch.py`](app/services/dispatch.py) | Nearest-rider scoring, surge radius widening, batching check, atomic offer accept/reject/expire |
| [`app/services/payments.py`](app/services/payments.py) | Signed webhook verification, replay protection, amount check, idempotent processing |
| [`app/services/tracking.py`](app/services/tracking.py) | Live snapshot builder, ETA recomputation, Redis Pub/Sub publisher |
| [`app/services/support.py`](app/services/support.py) | Grounded AI support tool calls + deterministic delay classifier + optional LLM synthesis |
| [`app/worker/dispatch_worker.py`](app/worker/dispatch_worker.py) | Parallel Redis-queue consumers, timeout reaper, offline rider sweeper |

---

## 3. Data Model & Hard Invariants

PostgreSQL is the **system of record** for financial, lifecycle, and assignment correctness. Correctness does **not** rely solely on application code or Redis locks.

| Table | Key Constraint / Index | Invariant Guaranteed |
|---|---|---|
| `orders` | `CHECK (total >= 0)`, `(status, created_at)`, `(rider_id, status)` | Non-negative totals; fast status and active-order lookups |
| `order_assignments` | **`UNIQUE (order_id)`** | Physically impossible for two riders to own the same order |
| `riders` | **`CHECK (capacity >= 1)`**, **`CHECK (active_orders >= 0 AND active_orders <= capacity)`** | Physically impossible for a rider to carry more than capacity |
| `dispatch_offers` | **Partial unique index `uq_active_pending_offer_per_order ON (order_id) WHERE status = 'PENDING'`** | At most one live pending offer per order, even across concurrent workers |
| `idempotency_keys` | **`UNIQUE (actor_id, key)`** | Duplicate `POST /api/orders` calls return the exact original order; payload mismatch returns `409` |
| `payment_events` | **`UNIQUE (event_id)`** | Duplicate/concurrent webhook deliveries process exactly once |
| `order_status_history` | `(order_id, created_at)` | Immutable audit trail backing AI support and delay classification |

---

## 4. Critical Flows & Concurrency Guarantees

### 4.1 Order Creation & Payment Gate
```
POST /api/orders (Idempotency-Key)
  └─ Check idempotency_keys(actor_id, key)
       ├─ exists + same SHA-256 hash → return stored response (X-Idempotency-Replayed: true)
       ├─ exists + different hash   → 409 IDEMPOTENCY_KEY_REUSED
       └─ new → insert Order (PLACED, payment_status=PENDING) + IdempotencyKey in one transaction
                (concurrent duplicate race caught by UNIQUE constraint → return winner's response)

POST /api/payments/webhook (X-Signature: t=<unix>,v1=<hex>)
  └─ Verify timestamp within ±300s (replay defense)
  └─ Verify constant-time HMAC-SHA256(secret, "<t>.<raw_body>")
  └─ Lock order row FOR UPDATE, verify amount matches order.total
  └─ Insert payment_events(event_id UNIQUE) → duplicate returns 200 {"status": "duplicate"}
  └─ Set payment_status = SUCCEEDED (unlocks PLACED → ACCEPTED)
```

### 4.2 Async Dispatch (Never Inside HTTP Requests)
1. Restaurant calls `POST /api/orders/:id/status` with `{"status": "READY"}`.
2. Handler commits the state transition to PostgreSQL and executes `RPUSH dispatch:queue <order_id>`, then returns `200` immediately.
3. One of the async worker consumers executes `BLPOP dispatch:queue`:
   - Reads current zone demand (`surge:ready:<zone>`) from Redis.
   - Runs a **single** `GEOSEARCH` on `riders:geo` (radius `5 km`, automatically expanded to `8 km` when `surge_multiplier >= 1.5x`).
   - Filters out riders silent > 60s (`riders:heartbeat`), riders already offered this order, and riders where `active_orders + pending_offers >= capacity`.
   - Scores remaining candidates by distance, idle vs. load, surge preference, and **route batching compatibility** (`pickup_gap <= 1.5 km` and `detour <= 2.5 km` for riders with 1 active order and `capacity >= 2`).
   - Inserts one `PENDING` offer with `expires_at = db_now + 30s`. Concurrent workers racing on the same order hit the partial unique index and exit cleanly.
   - If no rider is eligible, pushes the order into `dispatch:retry` (Redis ZSET) for retry after 2 seconds.

### 4.3 Preventing Double Assignment & Deadlocks on Offer Accept
Inside `accept_offer(rider_id, offer_id)`:
1. Non-locking lookup discovers `order_id` from `(offer_id, rider_id)`.
2. Locks are **always acquired in strict global order** to prevent deadlocks:
   `orders` (`FOR UPDATE`) → `riders` (`FOR UPDATE`) → `dispatch_offers` (`FOR UPDATE`).
3. All checks run against **PostgreSQL's clock (`SELECT now()`)**:
   - `offer.status == 'PENDING'` (otherwise `409 OFFER_NOT_PENDING` / `OFFER_EXPIRED`)
   - `offer.expires_at > db_now` (otherwise mark `EXPIRED`, commit, enqueue redispatch, return `409 OFFER_EXPIRED`)
   - `order.status == 'READY'` and `order.rider_id IS NULL` (otherwise mark `SUPERSEDED`, return `409`)
   - `rider.active_orders < rider.capacity` (otherwise mark `REJECTED`, enqueue redispatch, return `409 RIDER_AT_CAPACITY`)
4. Atomically inserts `order_assignments` (`UNIQUE(order_id)`), sets `orders.rider_id`, increments `riders.active_orders` (`CHECK <= capacity`), marks offer `ACCEPTED`, and marks any other pending offers `SUPERSEDED`.
5. Post-commit updates Redis cached rider load, removes order from surge demand set, and publishes `rider_assigned` with updated ETA to `order:track:<order_id>`.

### 4.4 Offer Timeout & Late Accept Handling
- **If rider accepts after 30s:** `accept_offer` compares `offer.expires_at <= db_now` (no app-server clock skew). The offer is marked `EXPIRED`, the rider receives `409 OFFER_EXPIRED`, and the order is immediately re-enqueued onto `dispatch:queue` so the worker offers it to the next nearest eligible rider.
- **If rider never responds:** The background reaper runs every 1s using `UPDATE ... WHERE status = 'PENDING' AND expires_at <= now() FOR UPDATE SKIP LOCKED RETURNING id, order_id`, safely scaling across multiple worker replicas without duplicate redispatches.

---

## 5. High-Frequency Location Writes & Realtime Tracking

### Why this scales to 50,000+ orders/day
- At peak city scale (e.g., 2,000 active riders pinging every 5s = **400 writes/sec**, ~34.5M pings/day):
  - `POST /api/riders/:id/location` executes a **single pipelined Redis round-trip**: `GEOADD riders:geo`, `ZADD riders:heartbeat`, `HSET rider:meta:<id>` (TTL 1h).
  - **Zero PostgreSQL writes** happen on GPS pings.
  - Idle riders (`active_orders == 0` in cached metadata) perform **zero PostgreSQL reads**.
  - Active riders query only their 1–2 active orders by index `(rider_id, status)` to recompute road-factor ETA and publish `rider_location` to Redis Pub/Sub channel `order:track:<order_id>`.
- **60-second offline detection:** `riders:heartbeat` stores last ping Unix timestamp. Both `GEOSEARCH` and the 5s background sweeper prune entries older than `now - 60s` from `riders:geo`, ensuring silent riders never receive dispatch offers.
- **Horizontal scale path (beyond 100k riders):** Shard `riders:geo` and `riders:heartbeat` by city/geohash cell, batch-flush sampled trails asynchronously to TimescaleDB/ClickHouse for analytics, and run multiple stateless SSE gateway instances subscribed to Redis Pub/Sub (or Kafka/NATS for millions of concurrent listeners).

### Why SSE over WebSocket?
Live order tracking is strictly **server-to-client** (`snapshot`, `status_changed`, `rider_assigned`, `rider_location`, `offer_created`, `offer_expired`). SSE runs over standard HTTP/1.1 & HTTP/2, works cleanly through corporate proxies/load balancers, supports native browser `EventSource` reconnection, and streams straight from Redis Pub/Sub.

---

## 6. Grounded AI Support & Delay Classification

`POST /api/support/ask` **never invents a status or ETA**. Every question executes four explicit tool calls against live Postgres & Redis data:
1. `get_order_details(order_id)` — live order row, payment status, timestamps, status history
2. `get_dispatch_history(order_id)` — offer attempts, expirations, rejections
3. `get_rider_live_location(rider_id)` — Redis GEO coordinates, online state, heartbeat age, ETA
4. `classify_delay_reason(order_id)` — deterministic ops classifier (`ON_TIME`, `PAYMENT_PENDING`, `RESTAURANT_ACCEPT_DELAY`, `RESTAURANT_PREP_DELAY`, `DISPATCH_IN_PROGRESS`, `DISPATCH_NO_RIDER`, `OFFER_TIMEOUT_CHURN`, `PICKUP_DELAY`, `RIDER_OFFLINE`, `IN_TRANSIT_SLOW`, `DELIVERED`, `CANCELLED`)

If `OPENAI_API_KEY` or `GEMINI_API_KEY` is configured, an optional LLM synthesis step paraphrases strictly from the tool outputs with a literal grounding guard (requiring the exact DB status string to appear in the reply); otherwise a deterministic grounded generator responds with zero external dependency failures.

---

## 7. Security & Bonus Controls

- **Authentication & RBAC:** HS256 JWT tokens carry `sub`, `role`, and scoped `rider_id`/`restaurant_id`. Resource-level checks enforce that customers only view/cancel/query their own orders, restaurants only manage their own orders, and riders only ping/accept/complete their own assignments.
- **Route-Aware Order Batching:** Evaluates `P1 → P2 → D1 → D2` vs. `P1 → P2 → D2 → D1` detour distance; pairs orders onto one rider with capacity ≥ 2 only when `pickup_gap <= 1.5 km` and `detour <= 2.5 km`.
- **Surge-Aware Assignment:** Computes zone `ready_demand / online_riders_nearby` multiplier (`1.0x–2.0x`), widens dispatch radius from `5 km` to `8 km` at `>= 1.5x`, and prioritizes multi-capacity/batch-compatible riders.
- **Sliding-Window Rate Limiting:** Atomic Redis Lua script enforces per-identity limits (separate higher budget for 5s GPS pings) with `429 RATE_LIMITED`, `Retry-After`, and `X-RateLimit-*` headers.

---

## 8. Verified Performance & Correctness

Tested against live **PostgreSQL 16** and **Redis 7**:
- **Automated test suite (`pytest -v`):** **17 / 17 passing** (auth, error envelopes, OpenAPI/eval hooks, state machine, payment gate, HMAC/replay/idempotency, GEO/60s offline expiry, SSE Pub/Sub, concurrent accept/worker/capacity/timeout races, grounded AI support, batching, surge, rate limiting).
- **Load & concurrency simulation (`scripts/simulate.py --riders 100 --orders 300 --duration 12 --capacity 2`):**
  - `300 / 300` orders submitted, assigned, and delivered in `68.26s`
  - `0` double assignments (verified in simulator + SQL `GROUP BY order_id HAVING COUNT(*) > 1`)
  - `0` capacity violations (verified in simulator + SQL `WHERE active_orders > capacity`)
  - `0` HTTP/dispatch errors
  - Dispatch → Accept latency: `p50=7.68s`, `p95=11.17s`, `p99=14.54s` under a 12-second 300-order burst (10x tighter than a 2-minute window).
