# FlashGuard — Project Plan

> A multi-tenant flash-sale platform that lets any store run limited-stock "drops"
> (sneakers, tickets, phone launches) under extreme concurrency — with zero overselling,
> graceful failure handling, and measured proof.

This document is the single source of truth for the project. It is written for an AI
coding assistant (Claude Code) and for the project owner. Read it fully before doing anything.

---

## 0. Instructions for Claude (read first)

1. **Do not write any application code yet.**
2. Read this entire plan.
3. Create a `CLAUDE.md` at the repo root for yourself, following Section 15 exactly.
4. After writing `CLAUDE.md`, reply with:
   - a short summary of your understanding of the project (5–10 lines),
   - a list of anything in this plan that is ambiguous, contradictory, or that you would
     do differently, with reasons.
5. Wait for the owner to review `CLAUDE.md` and answer your questions before starting Phase 0.

---

## 1. The problem

During a flash sale, thousands of buyers try to buy a small number of units at the same instant.
The naive backend logic is:

```
stock = SELECT stock FROM inventory WHERE id = X     -- read
if stock > 0:                                         -- check (in Python)
    UPDATE inventory SET stock = stock - 1            -- write
    create order
```

Under concurrency, many requests read the same value (e.g. `1`) before any of them writes,
so all of them pass the check and the system confirms more orders than units exist.
This is a **race condition**, specifically a **lost update / check-then-act (TOCTOU)** bug.
It never shows up with a handful of test users and always shows up under real sale traffic.

Real-world consequences:
- **Overselling** → cancelled orders, refunds, angry customers, support cost.
- **Underselling** (stock hidden by abandoned carts or stale holds) → lost revenue.
- **Crashes / slowdowns** from the traffic spike hammering the database.
- **Double orders / double charges** from retries and duplicate payment webhooks.
- **Drift** between a fast cache (Redis) and the database after a crash.

Reference reading (owner has read these):
- Shopify Engineering — "Scaling inventory reservations" (May 2026): https://shopify.engineering/scaling-inventory-reservations
- PostgreSQL docs — Transaction Isolation: https://www.postgresql.org/docs/current/transaction-iso.html
- Redis docs — Scripting with Lua: https://redis.io/docs/latest/develop/programmability/eval-intro/

---

## 2. Goals and non-goals

### Goals
- A working platform where merchants (tenants) create products and schedule sales, and buyers
  queue, reserve, pay, and receive confirmed orders.
- **Correctness under concurrency**: the invariants in Section 5 must hold under every test,
  benchmark, and chaos scenario (except the intentionally broken strategies).
- **Pluggable inventory strategies** behind one interface, so the same API and the same load test
  can compare naive vs. correct approaches with real numbers.
- **Realistic failure handling**: expiring holds, payment failures, duplicate webhooks, retries,
  late payments, Redis/worker crashes.
- **Measured proof**: reproducible benchmarks, metrics dashboards, and a README led by real numbers.
- **Learning**: the owner must be able to understand and defend every design decision.

### Non-goals (explicitly out of scope)
- End-user (buyer) authentication. Buyers are identified by an `X-Customer-Id` header — this is a
  simulation. Merchant authentication (API keys) IS in scope.
- A frontend / storefront UI. (A minimal Grafana dashboard is the only UI.)
- Shipping, tax, discounts, carts with multiple products. **One product per sale, quantity per
  reservation is small (1–N, bounded by per-customer limit).**
- Real money. Payments use a mock provider and Razorpay **test mode** only.
- Customer refunds. A `REFUND_REQUIRED` order is flagged and an outbox event is emitted; performing
  the refund is out of scope.
- Kubernetes. Docker Compose is the deployment target (optional single-VM deploy as stretch).

---

## 3. Tech stack (fixed — do not add dependencies without asking the owner)

| Concern | Choice |
|---|---|
| Language | Python 3.12 |
| Package manager | `uv` (with `pyproject.toml` + `uv.lock`) |
| Web framework | FastAPI + Uvicorn |
| Validation / settings | Pydantic v2, pydantic-settings |
| Database | PostgreSQL 16 |
| ORM / driver | SQLAlchemy 2.x (async) + asyncpg |
| Migrations | Alembic |
| Cache / counters / queues | Redis 7 (`redis.asyncio`), Lua scripts, Redis Streams, sorted sets |
| HTTP client | httpx (async) |
| Tokens | PyJWT (HS256) for waiting-room admission tokens |
| Payments | `PaymentProvider` abstraction: Mock provider (own service) + Razorpay test mode |
| Load testing | Locust + a custom asyncio/httpx burst script |
| Testing | pytest, pytest-asyncio, against **real Postgres and Redis** (never SQLite) |
| Lint / types | ruff (lint + format), mypy (strict on `app/` and `workers/`) |
| Logging | structlog (JSON logs, request_id propagation) |
| Metrics | prometheus-client; Prometheus + Grafana via Compose |
| Load balancer | nginx (for multi-replica phase) |
| CI | GitHub Actions |
| Orchestration | Docker Compose (with profiles: `core`, `observability`, `bench`) |
| App server | Uvicorn pinned to `--workers 1` per container; scale only through container replicas |
| Dev environment | WSL2 + Docker Desktop (WSL backend); repo lives inside the WSL filesystem; `make` from WSL |
| Webhook tunnel | cloudflared or zrok (Razorpay blocks `ngrok.io` webhook URLs), **dev-only**, for the manual Razorpay E2E run; never in Compose or CI |

---

## 4. Architecture overview

```
Locust / burst script  (simulated buyers)
        │
        ▼
     nginx  ──►  API replicas (FastAPI, 1..3)
                    │   ├─ Waiting room check (admission token)
                    │   ├─ Rate limiting (per tenant)
                    │   ├─ Idempotency layer
                    │   └─ InventoryStrategy (naive | local_lock | pessimistic | atomic | optimistic | redis_lua)
                    │
          ┌─────────┴──────────┐
          ▼                    ▼
       Redis                PostgreSQL  (source of truth for orders, payments, ledger)
  (counters, Lua,          ▲
   streams, queue)         │
          ▲                │
          └──── Workers ───┘
                ├─ sale_scheduler   (SCHEDULED → WARMING → LIVE → ENDED)
                ├─ admitter         (waiting room → lets buyers in)
                ├─ expiry_worker    (calls strategy.expire_due() to release expired holds)
                ├─ stream_persister (Redis Stream → Postgres, for redis_lua strategy)
                ├─ outbox_relay     (publishes outbox events / merchant webhooks)
                └─ reconciler       (detects & repairs Redis/Postgres/ledger drift)

  Mock payment service  ◄──►  API  (payments + webhooks, with configurable latency/failures/duplicates)
  Prometheus + Grafana  ◄──   /metrics on API and workers
```

Layering inside the API: **routes (thin) → services (business logic) → strategies / DB access**.
No business logic in route handlers.

Each worker is a **separate process/container**, never a thread inside the API.

---

## 5. Invariants (the definition of "correct")

These are checked by `benchmark/invariant.py`, by the `/admin/sales/{id}/invariants` endpoint,
and at the end of every concurrency test.

- **I1 — No oversell:** `sold ≤ total_units` for every sale.
- **I2 — Conservation:** `available + held + sold == total_units` at all times (after a
  reconciliation pass for the `redis_lua` strategy).
- **I3 — Non-negative:** `available`, `held`, `sold` are never negative.
- **I4 — One-to-one:** each reservation has at most one order; each order has at most one
  successful (captured) payment.
- **I5 — Ledger matches state:** replaying `inventory_ledger` deltas for a sale reproduces the
  current `inventory` counters exactly.
- **I6 — Per-customer limit:** for each (sale, customer), units held + sold ≤ `per_customer_limit`.
- **I7 — Idempotency:** repeating a request with the same `Idempotency-Key` returns the same
  response and causes no additional side effects.

The `naive` and `local_lock` strategies are **expected** to violate I1/I2 under concurrency
(that is their purpose). Every other strategy must never violate any invariant.

---

## 6. Domain model (PostgreSQL)

Conventions: UUID primary keys (uuid4) unless noted; all timestamps `timestamptz` in UTC;
**money as integer paise** (never floats); `tenant_id` present on all tenant-owned tables **from day one**
(a single seeded tenant is used until Phase 8 adds real multi-tenancy).

| Table | Key columns | Notes |
|---|---|---|
| `tenants` | id, name, api_key_hash, rate_limit_per_sec, created_at | API key stored hashed (SHA-256), shown once at creation |
| `products` | id, tenant_id, sku, name, price_paise | unique (tenant_id, sku) |
| `sales` | id, tenant_id, product_id, total_units, per_customer_limit, hold_ttl_seconds (default 300), waiting_room_enabled (bool, default false), admit_rate_per_sec (int, used when waiting room enabled), starts_at, ends_at, status | status: SCHEDULED, WARMING, LIVE, SOLD_OUT, ENDED; `starts_at` must be ≥ now + 10s at creation |
| `inventory` | sale_id (PK), tenant_id, available, held, sold, version | CHECK constraints: all ≥ 0; `version` for optimistic locking |
| `reservations` | id, tenant_id, sale_id, customer_id, quantity, status, expires_at, created_at, updated_at | status: HELD, CONFIRMED, EXPIRED, RELEASED; index on (status, expires_at). For `redis_lua`, rows are upserted (by id) on demand at checkout and by `stream_persister` |
| `orders` | id, tenant_id, sale_id, reservation_id (UNIQUE), customer_id, amount_paise, currency, provider, provider_order_id (nullable, UNIQUE per provider), status, created_at | status: PENDING_PAYMENT, PAID, FAILED, REFUND_REQUIRED |
| `payments` | id, tenant_id, order_id, provider, provider_payment_id (UNIQUE per provider), amount_paise, currency, status, raw_payload jsonb, created_at, updated_at | one row per payment attempt; status: FAILED, CAPTURED, REFUND_REQUIRED; at most one CAPTURED per order (partial unique index) |
| `processed_webhooks` | (provider, event_id) PK, received_at | inbound webhook dedupe |
| `inventory_ledger` | id (bigserial), tenant_id, sale_id, reservation_id, event_type, delta_available, delta_held, delta_sold, created_at | **append-only**; event_type: RESERVED, RELEASED, EXPIRED, SOLD, ADJUSTED |
| `idempotency_keys` | (tenant_id, customer_id, key) PK, sale_id (nullable), request_hash, status, locked_until (nullable), response_code, response_body jsonb, created_at | status: IN_PROGRESS, COMPLETED; 24h retention; see 8.5 |
| `outbox` | id (bigserial), tenant_id, aggregate_type, aggregate_id, event_type, payload jsonb, created_at, published_at (nullable) | written in the same transaction as the state change |
| `webhook_endpoints` (stretch) | id, tenant_id, url, secret, active | merchant webhook targets |
| `webhook_deliveries` (stretch) | id, outbox_id, endpoint_id, attempt, status, next_attempt_at, last_error | retries + dead-letter |

**Rule:** every change to `inventory` counters happens in the same transaction as the matching
`inventory_ledger` row (for DB-backed strategies). For `redis_lua`, the ledger row is written by
`stream_persister` (see Phase 6 and ADR-0002). `REFUND_REQUIRED` orders never took stock, so they
have no ledger entry.

---

## 7. Inventory strategies

Common interface (`app/strategies/base.py`), roughly:

```python
class InventoryStrategy(Protocol):
    name: str
    async def warm(self, sale_id: UUID) -> None: ...            # prepare (e.g. load Redis)
    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult: ...
    async def release(self, session: AsyncSession, reservation_id: UUID) -> bool: ...  # False if not live
    async def commit_sale(self, session: AsyncSession, reservation_id: UUID) -> bool: ...  # held → sold; False if not live
    async def expire_hold(self, session: AsyncSession, reservation_id: UUID) -> bool: ...  # one overdue hold (late payment)
    async def sales_with_due_holds(self, session: AsyncSession) -> list[UUID]: ...
    async def expire_due(self, session: AsyncSession, sale_id: UUID, limit: int) -> int: ...  # one sale; returns count
```

`ReserveCommand` carries sale_id, tenant_id, customer_id, quantity, reservation_id, expires_at and
per_customer_limit.

**The service owns the transaction** and passes its session to the strategy; a strategy never commits or
rolls back. This lets the service put other rows (idempotency key, ledger, outbox) in the same transaction
as the counter change. `local_lock` must hold its lock until after the commit, so the service
enters `strategy.guard(sale_id)` around the transaction. Methods are added to the protocol in the phase that first uses them
(`warm` and `reserve` in Phase 1). See ADR-0001.

`ReserveResult` is one of: `Reserved`, `SoldOut`, `CustomerLimitReached`, `Conflict` (retryable).

| Strategy | Mechanism | Expected result |
|---|---|---|
| `naive` | SELECT, check in Python, UPDATE. Optional `NAIVE_RACE_DELAY_MS` (demo only) widens the race window to make the bug reproducible | **Oversells** under concurrency |
| `local_lock` | Python `asyncio.Lock` per sale inside the process (relies on Uvicorn `--workers 1`) | Correct only while one process does all the writing. **Loses returned units to the expiry worker even with 1 replica** (a burst is too short to show it); **oversells with 3 replicas** (proves in-process locks don't work in distributed systems) |
| `pessimistic` | `SELECT ... FOR UPDATE` on the inventory row | Correct; latency grows under contention |
| `atomic` | Single `UPDATE inventory SET available = available - :q, held = held + :q WHERE sale_id = :id AND available >= :q RETURNING ...` | Correct; strong baseline |
| `optimistic` | Read with `version`, `UPDATE ... WHERE version = :v`, bounded retries with jitter | Correct; throughput degrades under high contention (retry storms) |
| `redis_lua` | Lua script atomically: check sold-out flag → check per-customer count → decrement available → increment held → write the reservation hash + add to the holds sorted set (score = expires_at) → set sold-out flag if available hits 0 → `XADD` reservation event to a Redis Stream. Postgres updated asynchronously by `stream_persister` | Correct; highest throughput; requires reconciliation |

Per-customer limit (I6) must be enforced **inside the same atomic step** as the decrement for every
correct strategy (same DB transaction, or inside the Lua script).

**Sold-out status:** when `available` hits 0, the reserve path sets `SOLD_OUT` in the same atomic step
(same DB transaction; for `redis_lua`, the sold-out flag inside the Lua script, with `sales.status`
following via `stream_persister`, and the reconciler repairing any drift). Release and expiry flip it
back to `LIVE` when units return. Consequence for `redis_lua`: `GET /v1/sales/{id}` status may briefly
lag the Redis truth during a live sale (record in ADR-0002).

**Hold ownership for `redis_lua`:** during a live sale, Redis owns hold state (reservation hash +
holds sorted set). `expire_due()` reads due holds from the sorted set and releases each one with
`end_hold.lua` (atomic, idempotent; also sells and expires). Checkout persists the reservation from Redis to Postgres on demand
(idempotent upsert by `reservation_id`). See ADR-0002.

Strategy is selected via `INVENTORY_STRATEGY` env var through `app/strategies/factory.py`.

---

## 8. Core flows

### 8.1 Sale lifecycle (`sale_scheduler` worker)
- Creation: reject `starts_at < now + 10s` (`422 SALE_STARTS_TOO_SOON`). If `starts_at` is less than 60s
  away, the create request moves the sale straight to `WARMING` and calls `strategy.warm()` before responding.
- `SCHEDULED` → `WARMING` at `starts_at - 60s`: create/verify `inventory` row, call `strategy.warm()`
  (load Redis counters, clear sold-out flag).
- `WARMING` → `LIVE` at `starts_at`.
- `LIVE` → `SOLD_OUT` set by the reserve path in the same atomic step that takes the last unit;
  release/expiry flip it back to `LIVE` (see Section 7).
- → `ENDED` at `ends_at`: stop accepting reservations. Remaining holds expire by themselves, because
  `expires_at` is never later than `ends_at`.

### 8.2 Buyer flow
1. **Join queue** (if waiting room enabled): `POST /v1/sales/{id}/queue` → ticket + position.
2. **Poll**: `GET /v1/sales/{id}/queue/{ticket_id}` → position, or `admission_token` once admitted.
3. **Reserve**: `POST /v1/sales/{id}/reservations` with `Idempotency-Key` and admission token →
   `201` hold with `expires_at`, or `409 SOLD_OUT`, `409 CUSTOMER_LIMIT_REACHED`, `403 ADMISSION_REQUIRED`
   (only when the sale has `waiting_room_enabled`; otherwise no token is needed).
4. **Checkout**: `POST /v1/reservations/{id}/checkout` (idempotent) → creates order
   `PENDING_PAYMENT` + provider order; returns payment details. `410 HOLD_EXPIRED` if too late.
   For `redis_lua`, checkout first upserts the reservation from Redis into Postgres (by `reservation_id`).
5. **Payment webhook**: `POST /v1/webhooks/payments/{provider}` → verify signature over the raw body → dedupe on
   provider event id → check provider order id, amount and currency against our order (a mismatch is never confirmed, but
   recorded and marked for refund) → in ONE transaction: payment captured, order PAID, reservation CONFIRMED,
   `commit_sale` (held → sold), ledger row, outbox event `order.confirmed`.
   For `redis_lua`, `commit_sale` first marks the hold SOLD in Redis, which decides between payment and expiry. The transaction then
   writes everything above except the counters and the ledger row: those follow through the stream. If the transaction does not commit,
   the provider's next delivery finds "already sold" and finishes the order; until then nothing closes the order as unpaid.
6. **Payment failed** → only the attempt is recorded. The order stays PENDING_PAYMENT and the hold stays, so the buyer can
   retry until the hold expires. Then the units return as for any expired hold and the order becomes FAILED. (Razorpay
   asks for this: a failed payment can still be captured later. See ADR-0004.)
7. **Release / cancel**: `DELETE /v1/reservations/{id}`. For `redis_lua`, Redis releases the hold and Postgres follows through the stream.

### 8.3 Hold expiry (`expiry_worker`)
A hold is expired once `expires_at <= now()` (database clock), wherever it is read; the worker only returns its stock.
Periodically calls `strategy.expire_due(sale_id, limit)` for each sale with due holds; each strategy releases its own expired holds
(ledger event EXPIRED), and multiple worker instances never process the same hold:
- DB strategies: claim in batches with `SELECT ... FOR NO KEY UPDATE SKIP LOCKED`
  (`status = HELD AND expires_at < now()`).
- `redis_lua`: read due entries from the holds sorted set (score ≤ now) and end each with `end_hold.lua`,
  which is atomic and a no-op if the hold is already gone.

### 8.4 Late payment edge case
If `payment.captured` arrives after the hold EXPIRED or was released (the overdue hold is expired first if the worker has not done
it yet; a successful re-reserve creates a new reservation, and the order points to it):
- if the sale is `ENDED` or past `ends_at` → order `REFUND_REQUIRED` immediately;
- otherwise try to atomically re-reserve the units, **respecting `per_customer_limit`**; if successful →
  confirm normally;
- otherwise → order `REFUND_REQUIRED`.
`REFUND_REQUIRED` emits outbox event `refund.required`, takes no stock and writes no ledger entry.
Performing the refund is out of scope. Document this in an ADR.

### 8.5 Idempotency
- Header `Idempotency-Key`, scoped per **(tenant_id, customer_id, key)**, required on reserve and checkout.
  The request hash covers method, path and body.
- **DB strategies, reserve:** the idempotency row is written as COMPLETED (with the response) in the
  **same transaction** as the reservation. The key's `INSERT ... ON CONFLICT DO NOTHING` is the first write,
  before the sale's status is checked, so a concurrent duplicate waits on the primary key; once the winner
  commits, it inserts nothing and replays the stored response. No IN_PROGRESS state is ever visible.
- **`redis_lua` reserve and checkout (all strategies):** first `INSERT ... ON CONFLICT DO NOTHING` a row
  with status IN_PROGRESS, request hash and a lease `locked_until = now() + 30s`. On completion, store the
  response and set COMPLETED. A request that finds an IN_PROGRESS row whose lease has expired may take it
  over (conditional `UPDATE ... WHERE locked_until <= now()`) and re-run; a former owner that finishes late
  must notice this and change nothing (the final transaction first locks the key and compares `locked_until`); the operation underneath must be
  safe to re-run (reservation_id / order upserts).
- **Checkout is safe to re-run** (e.g. after a lease takeover): if an order already exists for the
  reservation (`orders.reservation_id` is UNIQUE), reuse that order and its existing provider order instead
  of creating new ones. Pass a deterministic idempotency reference derived from our order id to the payment
  provider where it supports one: our order id as `receipt` (mock: same receipt, same order; Razorpay: with
  `unique_receipt: true`, which its guides describe but its API reference does not; the manual run checks it).
- **What is stored:** the response (status code + body) is saved on the key row **in the same transaction
  as the state change, before commit** (DB-strategy reserve), or in the transaction that sets COMPLETED
  (lease mode). Final outcomes are stored and replayed: `2xx` and business `4xx` such as
  `409 SOLD_OUT`, `409 CUSTOMER_LIMIT_REACHED`, `410 HOLD_EXPIRED`. Not stored (retrying may succeed or
  the request never reached the key): request-validation `422`, `422 IDEMPOTENCY_KEY_REUSED`,
  `409 REQUEST_IN_PROGRESS`, `409 SALE_NOT_LIVE`, `409 RESERVATION_CONFLICT`, `429 RATE_LIMITED`, `403 ADMISSION_REQUIRED`, and `5xx`. In DB mode these
  roll back with the transaction; in lease mode the IN_PROGRESS row is deleted so the client can retry at once.
- Same key + same hash + COMPLETED → replay stored response.
- Same key + same hash + IN_PROGRESS with a live lease → `409 REQUEST_IN_PROGRESS`.
- Same key + different hash → `422 IDEMPOTENCY_KEY_REUSED`.
- `expiry_worker` deletes keys older than 24 h. See ADR-0003.
- Inbound payment webhooks are deduped separately via `processed_webhooks`.

### 8.6 Waiting room
- Enabled per sale by `sales.waiting_room_enabled` (default false); admission rate from `sales.admit_rate_per_sec`.
- Redis sorted set per sale. Before `starts_at` the score is a keyed hash of sale and customer (fair shuffle, always the
  same for the same buyer); after start, score = arrival time (FIFO). The ticket carries the place, signed, so buyers bring
  the queue back if Redis loses it; nobody is admitted for 35 s after that. (Changed in Phase 8, ADR-0007.)
- `admitter` worker admits `admit_rate_per_sec` buyers/sec while units are available. The API signs the short-lived JWT
  admission token (sale, customer, `exp` = admission + 3 min) when the admitted buyer polls.
- Reserve endpoint verifies the token and that `customer_id` matches. An existing idempotent answer is replayed even if the
  token has expired; an expired token never starts a new reservation.
- **Sold-out fast path**: polls say `SOLD_OUT` without touching Postgres. A reserve still looks up its key first (D16).
- **Known limits:** customer ids are unverified (one person can hold many places), and buyer endpoints have no rate limit.

### 8.7 Rate limiting
Per-tenant token bucket implemented as a Redis Lua script; `429 RATE_LIMITED` with `Retry-After`. Only for the merchant API,
and open when Redis is down (ADR-0008). Buyer endpoints are not limited; nginx limits polls per ticket.

### 8.8 Outbox
State change and its event row are written in one transaction. `outbox_relay` polls unpublished rows
(`FOR UPDATE SKIP LOCKED`), publishes at least once (Redis Stream `fg:outbox`, bounded length, each copy with the same
`event_id`, ADR-0006; and, in stretch, merchant webhooks with
exponential backoff and a dead-letter state), then sets `published_at`.

### 8.9 Reconciliation (`reconciler`)
Changed in Phase 7 (ADR-0006). For each active/recent sale:
- Postgres strategies: compare the `inventory` row with the `reservations` by status and with the ledger
  replay. The reservations win. `naive`, `local_lock` and oversold sales are only reported.
- `redis_lua`: the Postgres counters plus the stream entries not yet applied must equal the Redis counters
  exactly; every reservation is compared too. On drift the sale is paused, checked again, and rebuilt in
  Redis under a new epoch.

No store is right about everything: what any of them says is **sold** stays sold, and `available` is always the
total minus held and sold. Unpaid orders whose hold has ended are asked about at the payment provider. Every finding is
logged and kept in `drift_reports`; the metric `inventory_drift_total` comes in Phase 9. Exposed via `POST /admin/reconcile`.

With Redis AOF `appendfsync everysec`, a Redis crash can lose up to ~1s of acknowledged reservations. `always` is the
default (D52); `everysec` stays a setting. The measurements are in ADR-0002.

---

## 9. API summary

Error responses use RFC 9457 `application/problem+json` with a stable `code` field.

**Merchant API** (header `X-API-Key`):
- `POST /v1/products`, `GET /v1/products/{id}`
- `POST /v1/sales` (accepts `waiting_room_enabled`, `admit_rate_per_sec`; `422 SALE_STARTS_TOO_SOON`
  if `starts_at < now + 10s`), `GET /v1/sales/{id}`, `GET /v1/sales/{id}/stats`

**Buyer API** (header `X-Customer-Id`, tenant inferred from sale):
- `POST /v1/sales/{id}/queue`, `GET /v1/sales/{id}/queue/{ticket_id}` (only when `waiting_room_enabled`)
- `POST /v1/sales/{id}/reservations` (Idempotency-Key, scoped per tenant + customer; admission token
  only when `waiting_room_enabled`)
- `POST /v1/reservations/{id}/checkout` (Idempotency-Key, scoped per tenant + customer)
- `DELETE /v1/reservations/{id}`
- `GET /v1/orders/{id}`

**Webhooks:** `POST /v1/webhooks/payments/{provider}` (signature verified; for Razorpay, HMAC-SHA256
of the raw body — **verify exact header names and event names against Razorpay's official docs when
implementing; do not guess**). Automated tests sign fake webhooks locally with the test secret; real
Razorpay webhooks reach a dev machine only through a dev-only tunnel (cloudflared or zrok) during the
manual E2E run.

**Admin / ops** (header `X-Admin-Token`, dev/bench only):
- `POST /admin/sales/{id}/reset`, `GET /admin/sales/{id}/invariants`, `POST /admin/reconcile`

**Health / metrics:** `GET /healthz` (liveness), `GET /readyz` (DB + Redis reachable; the DB check
uses its own pool of 1, so a full request pool is not reported as Postgres being down), `GET /metrics`

---

## 10. Folder structure

```
flashguard/
├── README.md
├── CLAUDE.md
├── docker-compose.yml          # profiles: core, observability, bench
├── Dockerfile
├── pyproject.toml / uv.lock
├── Makefile
├── .env.example
├── alembic.ini
├── .github/workflows/ci.yml
├── migrations/
│   ├── env.py
│   └── versions/
├── app/
│   ├── main.py                 # app factory, routers, lifespan
│   ├── config.py               # pydantic-settings
│   ├── core/
│   │   ├── errors.py           # problem+json errors, error codes
│   │   ├── security.py         # API key hashing, admin token, JWT admission tokens
│   │   └── logging.py          # structlog setup, request_id middleware
│   ├── db/
│   │   ├── session.py
│   │   ├── redis.py
│   │   └── models/             # tenant, product, sale, inventory, reservation, order,
│   │                           # payment, ledger, idempotency, outbox, webhooks
│   ├── schemas/                # Pydantic request/response models
│   ├── api/
│   │   ├── deps.py
│   │   ├── health.py
│   │   ├── admin.py
│   │   └── v1/                 # products, sales, queue, reservations, orders, webhooks
│   ├── strategies/
│   │   ├── base.py
│   │   ├── naive.py
│   │   ├── local_lock.py
│   │   ├── pessimistic.py
│   │   ├── atomic.py
│   │   ├── optimistic.py
│   │   ├── redis_lua.py
│   │   └── factory.py
│   ├── lua/                    # create.lua, reserve.lua, end_hold.lua (sell, release, expire), trim.lua, rate_limit.lua
│   ├── services/
│   │   ├── sales.py
│   │   ├── reservations.py     # hold state machine
│   │   ├── checkout.py
│   │   ├── ledger.py
│   │   ├── idempotency.py
│   │   ├── waiting_room.py
│   │   ├── rate_limit.py
│   │   ├── outbox.py
│   │   └── payments/           # base.py (PaymentProvider), mock.py, razorpay.py
│   └── observability/
│       └── metrics.py
├── workers/
│   ├── common.py               # shared run loop, graceful shutdown, metrics server
│   ├── sale_scheduler.py
│   ├── admitter.py
│   ├── expiry_worker.py
│   ├── stream_persister.py
│   ├── outbox_relay.py
│   └── reconciler.py
├── mock_payment/               # separate FastAPI service + Dockerfile
│   └── main.py                 # knobs: latency, failure rate, duplicate/delayed webhooks
├── benchmark/
│   ├── burst.py                # N concurrent reserve requests, counts oversells
│   ├── locustfile.py           # full buyer journey
│   ├── scenarios.py            # scenario definitions (Section 12)
│   ├── run_all.py              # runs every strategy × scenario
│   ├── invariant.py
│   ├── chaos.py                # docker-based fault injection
│   ├── report.py               # generates docs/benchmarks.md from results
│   └── results/                # generated CSV/JSON (one sample committed)
├── tests/
│   ├── conftest.py
│   ├── unit/
│   ├── concurrency/            # strategies under real concurrent load
│   └── integration/            # full flows: reserve → pay → confirm, expiry, webhooks
├── infra/
│   ├── nginx/nginx.conf
│   ├── prometheus/prometheus.yml
│   └── grafana/                # provisioning + dashboards/flash-sale.json
├── scripts/
│   └── seed.py
└── docs/
    ├── plan.md                 # this document (single source of truth)
    ├── architecture.md
    ├── benchmarks.md           # GENERATED by benchmark/report.py — never hand-edited
    └── decisions/              # ADRs: 0001-strategy-pattern.md, 0002-redis-source-of-truth.md, ...
```

Makefile targets (minimum): `up`, `down`, `logs`, `migrate`, `seed`, `test`, `test-concurrency`,
`lint`, `fmt`, `typecheck`, `burst`, `bench`, `bench-all`, `chaos`, `report`.

---

## 11. Phases (build in order; one phase at a time)

Each phase ends with: passing tests, updated `CLAUDE.md` status, an ADR if a significant decision
was made, and a summary to the owner. **Do not start the next phase without the owner's confirmation.**

Scope tiers: **Core = Phases 0–6** · **Stand-out = Phases 7–9** · **Stretch = Section 11.10**.

### Phase 0 — Foundation
- uv project, ruff, mypy, pytest config, structlog, pydantic-settings.
- Docker Compose: postgres, redis, api (profile `core`).
- FastAPI app factory, `/healthz`, `/readyz`, request_id middleware, problem+json error handler.
- Async SQLAlchemy session, Redis client, Alembic wired up.
- GitHub Actions CI: lint + typecheck + tests with Postgres/Redis service containers.
- Dev environment: WSL2 + Docker Desktop (WSL backend), repo inside the WSL filesystem; Uvicorn `--workers 1`.
- The owner creates the GitHub remote before Phase 0 ends.
- **Done when:** `make up` starts everything, `/readyz` returns 200, CI is green.

### Phase 1 — Domain model + naive strategy + proof of the bug
- Migrations for tenants, products, sales, inventory, reservations (seed one tenant).
- Strategy interface, factory, `naive` strategy, minimal `POST /v1/sales/{id}/reservations`.
- `scripts/seed.py`, `benchmark/burst.py`, `benchmark/invariant.py`, admin reset/invariants endpoints.
- **Done when:** `make burst` with 100 units and 2,000 concurrent requests shows oversells for `naive`
  and the invariant checker reports the violation clearly.

### Phase 2 — Correct DB strategies + concurrency test suite
- `local_lock`, `pessimistic`, `atomic`, `optimistic` (bounded retries + jitter).
- Per-customer limit enforced atomically.
- `tests/concurrency/`: every strategy run with many concurrent sessions against real Postgres;
  assert invariants (expect violations for `naive`; `local_lock` tested with 1 process here).
- **Done when:** all correct strategies pass concurrency tests repeatedly (run 20× without a flake).

### Phase 3 — Reservation lifecycle + ledger
- Holds with `expires_at`, release endpoint, `strategy.expire_due()` for DB strategies (SKIP LOCKED batches),
  `expiry_worker`.
- `inventory_ledger` written in the same transaction as every counter change; I5 check added.
- Merchant endpoints (Section 9): `POST /v1/products`, `GET /v1/products/{id}`, `POST /v1/sales`,
  `GET /v1/sales/{id}`, `GET /v1/sales/{id}/stats`, authenticated with `X-API-Key` (until then
  `scripts/seed.py` creates products and sales).
- Sale lifecycle + `sale_scheduler`, including SOLD_OUT ↔ LIVE in the reserve/release step and the
  10s / 60s creation rules.
- **Done when:** integration tests cover reserve → expire → stock returns, and ledger replay matches counters.

### Phase 4 — Idempotency
- `idempotency_keys` table + service, applied to reserve (checkout arrives in Phase 5): same-transaction mode for DB-strategy
  reserve, IN_PROGRESS + 30s lease with takeover for the rest (Section 8.5).
- **Done when:** tests prove duplicate concurrent requests with the same key create exactly one reservation,
  key reuse with a different body returns 422, two customers using the same key don't collide, and an
  expired lease can be taken over.

### Phase 5 — Orders + payments
- `orders`, `payments`, `processed_webhooks`, outbox table (write-only for now).
- `PaymentProvider` interface; `mock_payment` service with latency/failure/duplicate/delayed webhook knobs;
  Razorpay test-mode provider with signature verification.
- Checkout flow, webhook handling in one transaction, failed attempts and retries, unpaid orders, late-payment edge case.
- Automated tests sign fake webhooks locally; the Razorpay run uses a dev-only tunnel and is manual.
- **Done when:** integration tests pass with 30% failed payment attempts (followed by retries, plus holds that expire unpaid) and
  20% duplicate webhooks, all invariants hold,
  re-running checkout for the same reservation (including after a lease takeover) reuses the existing order
  and provider order and creates no duplicates, and one manual end-to-end run works against Razorpay test mode.

### Phase 6 — Redis + Lua strategy
- `reserve.lua` / `end_hold.lua`, sold-out flag, per-customer counter in Redis, reservation hash + holds
  sorted set, `XADD` inside the script.
- `expire_due()` for `redis_lua`; checkout upserts the reservation from Redis on demand.
- `stream_persister` worker using consumer groups (`XREADGROUP` / `XACK`), idempotent writes
  (reservation_id as the dedupe key).
- **Done when:** `redis_lua` passes the concurrency suite and invariants hold after the persister drains.

### Phase 7 — Outbox relay, reconciliation, chaos
- `outbox_relay` worker, `reconciler` worker + admin endpoint, drift metric.
- `benchmark/chaos.py` scenarios (Section 12.3).
- ADR-0002 documenting Redis durability trade-offs, with measured data.
- **Done when:** every chaos scenario ends with invariants passing after reconciliation, and results are recorded.

### Phase 8 — Multi-tenancy, rate limiting, waiting room, horizontal scaling
- Merchant API keys (hashed), tenant scoping on all queries, per-tenant rate limit (Lua token bucket).
- Waiting room (sorted set, fair shuffle, `admitter`, JWT admission tokens), sold-out fast path.
- nginx + 3 API replicas (each Uvicorn `--workers 1`); demonstrate `local_lock` oversells across replicas while correct strategies don't.
- **Done when:** tests cover tenant isolation (tenant A cannot see/act on tenant B's data) and the
  multi-replica benchmark is recorded.

### Phase 9 — Observability, full benchmarks, documentation
- Metrics: request latency histograms, reservations by result, oversell gauge, lock wait / retry counts,
  queue length, drift, worker lag, DB pool saturation. Grafana dashboard provisioned automatically.
- `run_all.py` + `report.py` generate `docs/benchmarks.md`.
- CI job running a small burst test that fails the build on any invariant violation.
- README (Section 13), `docs/architecture.md`, ADRs complete.
- **Done when:** a fresh clone → `make up && make bench-all && make report` reproduces the README table.

### 11.10 Stretch (only after Phase 9)
- Merchant webhooks with retries, exponential backoff, dead-letter state, replay endpoint.
- Waitlist: notify the next customer when an expired hold frees a unit.
- Deploy to a single VM / Railway / Fly.io with a public read-only Grafana.

---

## 12. Testing and benchmarking

### 12.1 Testing rules
- Always test against real Postgres and Redis (Compose services / CI service containers). Never SQLite.
- Concurrency tests use many independent DB sessions/connections with `asyncio.gather`, not one shared session.
- Every concurrency and integration test ends with an invariant check.
- Tests must be deterministic; repeat-run critical concurrency tests to catch flakes.
- The `naive` test asserts that oversell **does** happen (with the demo race delay enabled) — this is
  evidence, not a failure.

### 12.2 Benchmark scenarios
"Correct strategies" = `pessimistic`, `atomic`, `optimistic`, `redis_lua`.

| ID | Scenario | Setup | Strategies |
|---|---|---|---|
| S1 | Burst | 100 units, 2,000 simultaneous reserve requests, 1 replica | all six |
| S2 | Sustained journey | 1,000 units, Locust users = the machine's measured maximum (record how it was measured), ramping over 60s, full reserve → checkout → pay | `atomic`, `pessimistic`, `redis_lua` |
| S3 | Multi-replica | S1 against 3 replicas behind nginx | `local_lock` + correct strategies |
| S4 | Hot contention | 10 units, 5,000 requests (stress lock/retry behaviour) | correct strategies |

Metrics per run: oversold count, invariant pass/fail, throughput (req/s), p50/p95/p99 latency, error
rate by code, retries (optimistic), lock wait (pessimistic).

Rules: run each listed strategy × scenario **3 times and report the median**; record machine specs
(CPU, cores, RAM, OS/WSL and Docker versions) and config in the results; results are written to `benchmark/results/` and `docs/benchmarks.md` is generated
from them. **Never fabricate, estimate, or hand-edit benchmark numbers.**

### 12.3 Chaos scenarios
| ID | Fault |
|---|---|
| C1 | Kill Redis mid-sale, restart after 5s |
| C1b | Kill Redis and delete its data |
| C2 | Kill `stream_persister` mid-sale, restart after 10s |
| C1q | C1b while buyers wait in a queue |
| C3 | Kill one API replica mid-sale; behind nginx: kill (C3k), stop (C3s), freeze (C3f) |
| C4 | Payment provider: 30% failures + 20% duplicate webhooks + delayed webhooks past hold expiry |
| C5 | Kill `expiry_worker` while holds are expiring |
| C6 | Payment provider never delivers some webhooks |
| C7 | Kill `outbox_relay` while it publishes |
| C8 | Kill `admitter` while buyers wait |

Each ends with reconciliation + invariant check; record drift found and repaired.

---

## 13. README structure (Phase 9)
1. One-line pitch + the benchmark results table (generated numbers only).
2. "The problem": the race-condition timeline diagram.
3. Architecture diagram.
4. How each failure mode is handled (oversell, holds, idempotency, payments, crashes, spikes).
5. Design decisions & trade-offs (links to ADRs).
6. Quick start (`make up`, `make seed`, `make burst`, `make bench-all`).
7. What I'd change at 100× scale.

---

## 14. Coding conventions and working agreements

### Code
- Type hints everywhere; mypy strict on `app/` and `workers/`; ruff clean.
- Async throughout; no blocking I/O in async code; no ORM lazy loading (explicit loads only).
- Routes are thin; business logic lives in `services/`; inventory logic lives in `strategies/`.
- Configuration only via environment variables (`app/config.py`); document every variable in `.env.example`.
- Uvicorn always runs with `--workers 1`; scale only through container replicas.
- Money as integer paise; time as UTC `timestamptz`; IDs as UUIDs.
- Every DB transaction boundary is explicit and visible in the service code.
- Structured logs with `request_id`, `tenant_id`, `sale_id` where available. No `print`.
- Small, focused commits using Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `chore:`).
- One branch per phase (`phase-0-foundation`, ...).

### Working with the owner (important)
- **The owner is building this to learn and to defend it in interviews.** Explain non-obvious decisions in
  plain language, including the trade-off and the alternative you rejected.
- Before starting a phase, present a short plan for that phase (files to create/change, approach, risks)
  and wait for approval.
- Work one phase at a time. Stop at the end of each phase and summarise what was built, how to verify it,
  and what the owner should understand before moving on.
- Do not add dependencies, services, or scope beyond this plan without asking.
- When unsure about an external API (Razorpay, Redis command behaviour, PostgreSQL locking semantics),
  check official documentation instead of guessing, and cite it.
- Write an ADR (`docs/decisions/NNNN-title.md`: context, decision, alternatives, consequences) for every
  significant decision.
- Keep `CLAUDE.md` up to date: current phase, completed phases, decisions made, open questions.
- Never fabricate benchmark results, test outcomes, or claims in the README.

---

## 15. How to write CLAUDE.md

Create `CLAUDE.md` at the repo root. It is loaded into every future session, so keep it **concise
(aim for under ~200 lines)** and point to `plan.md` for detail instead of copying it. It must contain:

1. **Project summary** — 3–5 lines: what FlashGuard is and the problem it solves.
2. **Current status** — current phase, completed phases, next step (update at the end of every phase).
3. **Stack** — one compact list.
4. **Commands** — how to run, test, lint, typecheck, migrate, seed, benchmark (Makefile targets).
5. **Architecture map** — where things live (one line per top-level folder / key module) and the layering rule.
6. **Invariants I1–I7** — one line each; state they must hold for every correct strategy.
7. **Strategies** — one line each with expected behaviour.
8. **Conventions** — the key coding rules from Section 14 (short form).
9. **Working agreements** — the owner-collaboration rules from Section 14, verbatim in intent.
10. **Hard rules / never do** — e.g. never use SQLite for tests, never hand-edit `docs/benchmarks.md`,
    never fabricate numbers, never add dependencies without asking, never put business logic in routes,
    never start the next phase without confirmation.
11. **Decisions log** — list of ADRs (initially empty or with planned ADR titles).
12. **Open questions** — anything unresolved.

After writing it, follow Section 0 step 4.
