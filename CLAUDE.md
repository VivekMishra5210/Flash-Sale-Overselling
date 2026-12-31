# FlashGuard — CLAUDE.md

Full spec: `docs/plan.md` (single source of truth). This file is the short form; when in doubt, read the plan.

## 1. Project summary
FlashGuard is a multi-tenant flash-sale backend: merchants schedule limited-stock "drops", buyers queue,
reserve, pay, and get confirmed orders under extreme concurrency. It exists to prove, with measured
benchmarks, how to avoid overselling (the check-then-act race), and to handle expiring holds, retries,
duplicate payment webhooks, and Redis/worker crashes. Pluggable inventory strategies (naive → redis_lua)
run behind one interface so the same load test compares them. The owner builds it to learn and to defend it in interviews.

## 2. Current status
- **Current phase:** Phase 9 (observability, benchmarks, documentation), branch `phase-9-benchmarks-docs`: **built 2026-12-28**, waiting for the owner's review and merge (merge commit, not squash: the result files name commits).
  Plan and report: `docs/phases/phase-9.md`.
- **Completed phases:** Phase 0 (Foundation): merged into `main`, CI green (confirmed 2026-12-18).
  Phase 1 (Domain model + naive strategy): merged into `main` (PR #2), CI green (confirmed 2026-12-20).
  Phase 2 (Correct DB strategies + concurrency tests): merged into `main` (PR #3), CI green (confirmed 2026-12-20).
  Phase 3 (Reservation lifecycle + ledger): merged into `main` (PR #4), CI green (confirmed 2026-12-23).
  Phase 4 (Idempotency): merged into `main` (PR #5), CI green (confirmed 2026-12-23).
  Phase 5 (Orders + payments): merged into `main` (PR #6), CI green (confirmed 2026-12-24).
  Phase 6 (Redis + Lua strategy): merged into `main` (PR #7), CI green (confirmed 2026-12-25). Core tier complete.
  Phase 7 (Outbox relay, reconciliation, chaos): merged into `main` (PR #8), CI green (confirmed 2026-12-25).
  Phase 8 (Merchant separation, rate limits, waiting room, three containers): merged into `main` (PR #9), CI green (confirmed 2026-12-26).
- **Next step:** the owner pushes, opens the pull request, waits for CI and the workflow `quickstart` (it starts by itself on the push), and merges. Step 98 (published image) was skipped. No next phase is approved.
- Scope tiers: Core = Phases 0–6 · Stand-out = 7–9 · Stretch = 11.10 (only after Phase 9).

## 3. Stack (fixed: ask before adding anything)
Python 3.12 · uv (`pyproject.toml` + `uv.lock`) · FastAPI + Uvicorn · Pydantic v2 + pydantic-settings ·
PostgreSQL 16 · SQLAlchemy 2.x async + asyncpg · Alembic · Redis 7 (`redis.asyncio`, Lua, Streams, sorted sets) ·
httpx · PyJWT (HS256) · PaymentProvider: mock gateway only · Locust + asyncio/httpx burst script ·
pytest + pytest-asyncio · ruff · mypy (strict on `app/`, `workers/`) · structlog · prometheus-client + Prometheus + Grafana ·
nginx · GitHub Actions · Docker Compose (profiles `core`, `observability`, `bench`).
Dev: WSL2 + Docker Desktop (WSL backend), repo inside the WSL filesystem. Uvicorn always `--workers 1`; scale via replicas.

## 4. Commands (run from WSL; `make help` lists them)
| Task | Command |
|---|---|
| Start / stop / logs (real since Phase 0) | `make up` · `make down` · `make logs` |
| Migrate / seed (real) | `make migrate` · `make seed` |
| Tests (real; need `make up`) / concurrency suite 20× (real) | `make test` · `make test-concurrency` (`REPEAT=5`) |
| Lint / format / types (real) | `make lint` · `make fmt` · `make typecheck` |
| Burst (real; needs `make up migrate seed`; resets the demo sale) | `make burst` · `make burst STRATEGY=redis_lua` (restarts api and workers with it) · `make burst ARGS="--requests 500"` |
| Check a sale's invariants from Postgres, and from Redis if it owns the stock (real) | `uv run python -m benchmark.invariant [SALE_ID]` |
| Dashboard on http://localhost:3000, Prometheus on 9090 (real) | `make observe` · `make test-alerts` |
| One quick round / all 54 runs, about two hours, nothing else may run / write `docs/benchmarks.md` and the README table (real; own stack) | `make bench` · `make bench-all` (`ARGS="--resume FILE"`) · `make report` |
| What CI proves: correct strategies sell exactly 20 units, `naive` is caught (real; needs `make up migrate`) | `make proof` |
| Chaos (real; own Compose project and ports, needs no `make up`) | `make chaos` · `make chaos ARGS="C1b --strategy redis_lua --repeat 3"` |
| Three API containers behind nginx, port 8080 (real) | `make scale` |
| Waiting rooms (real; off by default) | `WAITING_ROOMS=on` and `ADMISSION_SECRET` in `.env`, see `.env.example` |
| Another merchant with an API key (real) | `uv run python -m scripts.create_tenant --help` |
| 1 against 3 containers · 10,000 waiting buyers (real; own stack) | `uv run python -m benchmark.scale compare` (or `local-lock`) · `uv run python -m benchmark.waiting_room` |
| Look for drift now, and repair (real) | `POST /admin/reconcile?sale_id=…` with `X-Admin-Token` |

## 5. Architecture map
Layering rule: **routes (thin) → services (business logic) → strategies / DB access.** No business logic in routes.
Every worker is a **separate process/container**, never a thread in the API.

- `app/main.py`: app factory, routers, lifespan · `app/config.py`: pydantic-settings (only config source)
- `app/core/`: problem+json errors, security (API key hash, admin token, JWT), structlog + request_id,
  `admission.py` (signs places, tickets, admission tokens)
- `app/db/`: async session, `merchant.py` (the second net between merchants), Redis client, SQLAlchemy models
- `app/schemas/`: Pydantic request/response models
- `app/api/`: deps, health, admin, `v1/` routes (products, sales, queue, reservations, orders, webhooks)
- `app/strategies/`: `InventoryStrategy` protocol (`base.py`), one file per strategy, `factory.py` (`INVENTORY_STRATEGY` env)
- `app/lua/`: `create.lua`, `reserve.lua`, `end_hold.lua` (sell, release, expire), `trim.lua`, `snapshot.lua`, `restore.lua`, called only through
  `app/strategies/redis_stock.py`; `queue_enter.lua`, `queue_poll.lua`, `queue_admit.lua` (`waiting_room.py`); `rate_limit.lua`
- `app/services/`: sales, reservations (hold state machine), checkout, ledger, idempotency, waiting_room, rate_limit, outbox, `payments/`,
  `stream.py` (applies the events of `redis_lua` to Postgres), `drift.py` (finds drift), `reconcile.py` (repairs it), `payments/polling.py` (asks the provider)
- `app/observability/metrics.py`: all metrics, served on port 9100 of every process (never published); `app/services/overview.py`: state of the whole
  system, reported by the reconciler only · `infra/prometheus/` (scraping, alerts and their tests) · `infra/grafana/` (dashboard)
- `workers/`: sale_scheduler, admitter, expiry_worker, stream_persister, outbox_relay, reconciler (+ `common.py` run loop)
- `mock_payment/`: separate FastAPI service (port 8001) with latency/failure/duplicate/delayed-webhook knobs (`MOCK_*` env);
  imports nothing from `app/`
- `benchmark/`: burst, locustfile, scenarios, run_all, rules (when a run is rejected), machine (clock, power, CPU), proof (CI), invariant, chaos (`chaos_stack.py`: the only code that may touch its containers), scale, waiting_room, load (several client processes), report, `results/`
- `tests/`: `unit/`, `concurrency/`, `integration/`
- `migrations/`: Alembic · `infra/`: nginx, prometheus, grafana · `scripts/seed.py`
- `docs/`: `plan.md`, `architecture.md`, `benchmarks.md` (generated), `decisions/` (ADRs)

## 6. Invariants (must hold for every correct strategy, in every test/benchmark/chaos run)
- **I1 No oversell:** `sold ≤ total_units`.
- **I2 Conservation:** `available + held + sold == total_units` (for `redis_lua`: after reconciliation).
- **I3 Non-negative:** `available`, `held`, `sold` ≥ 0.
- **I4 One-to-one:** ≤ 1 order per reservation; ≤ 1 captured payment per order.
- **I5 Ledger matches state:** replaying `inventory_ledger` deltas reproduces `inventory` counters exactly.
- **I6 Per-customer limit:** per (sale, customer), held + sold ≤ `per_customer_limit`.
- **I7 Idempotency:** same `Idempotency-Key` → same response, no extra side effects.

Checked by `benchmark/invariant.py`, `GET /admin/sales/{id}/invariants`, and at the end of every concurrency/integration test.
Only `naive` and `local_lock` are *expected* to violate I1/I2 (that is their purpose).

## 7. Strategies
- `naive`: SELECT, check in Python, UPDATE (optional `NAIVE_RACE_DELAY_MS`). **Oversells.**
- `local_lock`: per-sale `asyncio.Lock` in-process (needs `--workers 1`). Correct only while one process does all the writing: **loses returned units to the expiry worker even with 1 replica, oversells with 3.**
- `pessimistic`: `SELECT … FOR UPDATE`. Correct; latency grows with contention.
- `atomic`: single conditional `UPDATE … WHERE available >= :q RETURNING`. Correct; strong baseline.
- `optimistic`: `version` check + bounded retries with jitter. Correct; degrades under hot contention.
- `redis_lua`: one Lua script checks sold-out flag + customer count, moves available→held, writes the reservation hash + holds sorted set, `XADD`s an event; Redis owns holds during the sale; `stream_persister` writes Postgres async. If Redis
  loses its data, the reconciler rebuilds the sale (ADR-0006); in our measurement slower than `atomic` when most buyers are refused,
  faster when most succeed (`docs/phases/phase-6.md`). Postgres counters and ledger follow through the stream.

The per-customer limit (I6) and the SOLD_OUT flip are done **inside the same atomic step** as the decrement (same DB tx or same Lua script).
Every strategy implements `release()` and `expire_due()` (one shared version for Postgres: `app/strategies/postgres.py`; Redis has its own); `expiry_worker` only calls it.

## 8. Conventions
- Type hints everywhere; mypy strict (`app/`, `workers/`); ruff clean.
- Async throughout; no blocking I/O in async code; no ORM lazy loading.
- Config only via env vars in `app/config.py`; document every variable in `.env.example`.
- Money = integer paise; time = UTC `timestamptz`; IDs = UUID4; `tenant_id` on tenant-owned tables from day one.
- Every inventory counter change happens in the same transaction as its ledger row (DB strategies).
- Lock order everywhere: persister lock → idempotency key or webhook event → order → reservation → inventory → sale (ADR-0002 to 0005).
- `redis_lua` (ADR-0002): Redis is always called before Postgres commits, and every script is safe to repeat. Only `stream_persister` moves the
  counters and ledger of such a sale, and the reconciler while the sale is paused; only the webhook writes `CONFIRMED`. Save the reservation id before calling Redis.
- `sales.stock_epoch` says who owns the stock: empty = Postgres. Every Postgres query that ends or takes holds must check it (`in_postgres()`).
- A session of the API sees no merchant's data until `limit_to` / `one_merchant` / `all_merchants` (ADR-0008). A new route must be classified in `tests/routes.py`; a new
  use of `all_merchants` must be added to the list in `test_merchant_separation.py`. Every query still filters by itself.
- The waiting room never decides who gets a unit. An existing idempotent answer comes before every check of the token; an expired token never begins anything (ADR-0007).
- No poll answer may exceed `LONGEST_POLL_S`, and `PAUSE_AFTER_LOSS` must stay longer than it. The queue's keys do not depend on `stock_epoch`.
- `ADMISSION_SECRET` has no default anywhere; the API does not start without it when `WAITING_ROOMS=on`. Tests and benchmarks make a random one.
- nginx: never `non_idempotent`. No transaction of the API may pause for 5 s (`IDLE_IN_TRANSACTION_S`): Postgres ends it.
- Anything unclear about Redis stock is `503 STOCK_UNAVAILABLE`, never "sold out". Only the reconciler rebuilds stock, in a new epoch, after subtracting every
  promise (D53, ADR-0006).
- Whatever saves a result of `redis_lua` (reserve, checkout, release, payment) calls `strategy.require_open()` in that same transaction: right epoch, not paused.
- "Redis does not know this hold" never means "the hold has ended".
- The ledger is only added to. A repair that cannot name the real event writes one `ADJUSTED` row.
- The provider is never called with a transaction open. The outbox promises at least once and no order; consumers skip known `event_id`s.
- A webhook is a claim: check it against our order before acting. Captured money ends on a `PAID` order or is marked
  `REFUND_REQUIRED` with an outbox event; never neither (ADR-0004).
- A final "no" that must be replayed is a `Rejection`; any other `AppError` rolls back and is not stored (ADR-0003).
- Time is compared with the clock of the store that decides: Postgres `now()`, or Redis `TIME` inside the scripts for `redis_lua`. Never a
  container clock. A hold is expired once `expires_at <= now()`; use `hold_is_live()` / `hold_is_overdue()`, not the bare status.
- State change + outbox row in one transaction.
- Metrics: no label that grows with use (`LABELS` in `tests/integration/test_metrics.py` is the list). Durations use `clock()` from `app/observability/metrics.py`.
- Transaction boundaries are explicit and visible in service code.
- Errors: RFC 9457 `application/problem+json` with a stable `code`.
- Idempotency keys are scoped per (tenant_id, customer_id, key); see plan 8.5 for the two modes.
- structlog JSON logs with `request_id`, `tenant_id`, `sale_id` where available. No `print`.
- Conventional Commits (`feat:`, `fix:`, `test:`, `docs:`, `chore:`); one branch per phase (`phase-N-name`), created by the owner.

## 9. Working agreements with the owner
- The owner is building this to learn and to defend it in interviews: explain non-obvious decisions in plain
  language, including the trade-off and the rejected alternative.
- Before a phase: present a short plan (files, approach, risks) and **wait for approval**.
- One phase at a time. At the end of a phase: tests passing, this file's status updated, ADR if needed, and a summary
  of what was built, how to verify it, and what the owner should understand.
- No new dependencies, services, or scope beyond the plan without asking.
- Unsure about an external system (Redis, PostgreSQL locking)? Check official docs, cite them, don't guess.
- Write an ADR (`docs/decisions/NNNN-title.md`: context, decision, alternatives, consequences) for every significant decision.
- Keep this file current: phase, completed phases, decisions, open questions.

## 10. Hard rules: never
- Never run git commit, git push, or create/switch branches. The owner does all git operations. At the end of a phase, suggest a commit message and the list of files to commit.
  - **Exception, Phase 4 only, now over** (owner, 2026-12-23): Claude may commit, and only commit, after each completed step (at most 9)
    on `phase-4-idempotency`. Never push, merge, switch branches, rebase, amend or force. Message format, exactly:
    `41 - <what this step did>` for step 1, `42 - …` for step 2; a fix to a committed step is a new commit `41a - <fix>`.
    Every commit passes `make lint typecheck test`. Stop only if correctness cannot be guaranteed, or for a new dependency, a
    change outside Phase 4, or anything irreversible: commit what is safe, write the blocker in `docs/phases/phase-4.md`.
  - **Exception, Phase 5 only, now over** (owner, 2026-12-23): the same rules on branch `phase-5-orders-payments`, messages `51 - …` to `59 - …`,
    fixes `51a - …`.
  - **Exception, Phase 6 only, now over** (owner, 2026-12-24): the same rules on branch `phase-6-redis-lua`, messages `61 - …` to `69 - …`,
    fixes `61a - …`. If something differs from the plan, take the option that keeps every invariant safe and record it here and in an ADR.
  - **Exception, Phase 7 only, now over** (owner, 2026-12-25): the same rules on branch `phase-7-reconcile-chaos`, messages `71 - …` to `79 - …`,
    fixes `71a - …`.
  - **Exception, Phase 8 only, now over** (owner, 2026-12-25): the same rules on branch `phase-8-scale-waiting-room`, messages `81 - …` to `89 - …`,
    fixes `81a - …`.
  - **Exception, Phase 9 only** (owner, 2026-12-26): the same rules on branch `phase-9-benchmarks-docs`, messages `91 - …` to `99 - …`,
    fixes `91a - …`. Also stop if the scan of the history finds a real secret. While something is measured, nothing else runs.
- Never add `Co-Authored-By`, `Claude-Session` or "Generated with Claude Code" lines to commits or PR text (owner, 2026-12-26).
  Existing commits are not amended for it.
- Never write code for a phase that hasn't been approved, and never start the next phase without the owner's confirmation.
- Never use SQLite, or fake/mock Postgres or Redis, in tests: always real Postgres + Redis. (Mocking the
  *payment provider* is expected: the `mock_payment` service and locally signed fake webhooks.)
- No test or script calls a real payment gateway.
- Never share one DB session across concurrent tasks in concurrency tests.
- Never hand-edit `docs/benchmarks.md`: it is generated by `benchmark/report.py`.
- Never fabricate, estimate, or round benchmark numbers, test outcomes, or README claims.
- Never add dependencies without asking.
- Never put business logic in route handlers.
- Never run workers as threads inside the API.
- Never use floats for money.

## 11. Decisions log (ADRs in `docs/decisions/`)
Written:
- 0001: Inventory strategies behind one interface; the service owns the transaction; why the limit check is safe (`0001-inventory-strategy-pattern.md`)
- 0005: Hold lifecycle, lock order, ledger opening balance (`0005-hold-lifecycle-and-ledger.md`)
- 0003: Idempotency: same transaction where possible, a lease where not (`0003-idempotency.md`)
- 0004: Payments: webhooks as claims, late payments, refunds (`0004-late-payments.md`)
- 0002: `redis_lua`: Redis owns the stock, Postgres follows; crashes, one persister, durability (`0002-redis-owns-the-stock.md`)
- 0006: Finding and repairing drift, the epoch fence, asking the provider, the outbox (`0006-reconciliation-and-outbox.md`)
- 0007: Waiting room: signed places, admission, the order of the checks (`0007-waiting-room.md`)
- 0008: Merchants kept apart twice, rate limit, nginx and three containers (`0008-merchants-and-scaling.md`)
- 0009: How we measure; the lease stays in Postgres and nginx waits 35 s, with numbers (`0009-measuring.md`)

Owner decisions (2026-12-17), already reflected in `docs/plan.md`:
- D1 Idempotency keys scoped by (tenant_id, customer_id, key).
- D2 DB-strategy reserve: idempotency row in the same tx as the reservation, no IN_PROGRESS. `redis_lua` reserve and all checkouts: IN_PROGRESS with a ~30s lease (`locked_until`), takeover after expiry. → ADR-0003
- D3 `redis_lua`: Redis owns holds during a live sale (reservation hash + holds zset by expires_at, written by Lua). Expiry is `strategy.expire_due()`. Checkout upserts the reservation into Postgres by reservation_id. → ADR-0002
- D4 Customer refunds out of scope; `REFUND_REQUIRED` orders take no stock and have no ledger entry; `REFUNDED` removed from ledger event types and order statuses (`REFUND_REQUIRED` kept).
- D5 `tenant_id` added to `inventory`, `payments`, `inventory_ledger`.
- D6 `sales.waiting_room_enabled` (default false) and `sales.admit_rate_per_sec`.
- D7 Reserve path sets SOLD_OUT in the same atomic step; release/expiry flip back to LIVE. Reject `starts_at < now + 10s`; warm immediately if < 60s away.
- D8 Late-payment re-reserve respects `per_customer_limit`; ENDED sale → straight to `REFUND_REQUIRED`. → ADR-0004
- D9 (only about trying a real gateway by hand) dropped, see D51.
- D10 Dev env: WSL2 + Docker Desktop (WSL backend), repo in the WSL filesystem; keep `make`.
- D11 Uvicorn pinned to `--workers 1`; scale only through container replicas.
- D12 Plan stays at `docs/plan.md`.
- D13 Owner creates the GitHub remote before Phase 0 ends.
- D14 Benchmarks: S1 all strategies; S2 only atomic/pessimistic/redis_lua, users = measured machine max; S3 local_lock + correct; S4 correct only. Record machine specs.

- D15 (2026-12-18) `redis_lua` SOLD_OUT: Lua sets the Redis flag; `sales.status` catches up via `stream_persister`; reconciler fixes drift. `GET /v1/sales/{id}` status may briefly lag during a live sale. → ADR-0002
- D16 (2026-12-18) Idempotency response is saved on the key row in the same tx as the state change, before commit. Final outcomes (2xx, business 4xx like `409 SOLD_OUT`) are stored and replayed; validation/422 reuse/409 in-progress/429/403/5xx are not (approved 2026-12-18). Checkout is safe to re-run: an existing order for the reservation (`orders.reservation_id` UNIQUE) and its provider order are reused, never recreated; a deterministic idempotency reference is passed to the provider where supported. → ADR-0003
- D17 (2026-12-18) Keep SQLAlchemy 2.1.x (2.0-style API); the plan's stack table now says 2.x.
- D18 (2026-12-18) The request log line for successful `/healthz` and `/readyz` is DEBUG, failures are WARNING; other paths stay INFO. Built in Phase 1.

- D19 (2026-12-18) The service owns the transaction and passes the session to the strategy; `local_lock` needs a hook to hold its lock until after commit (Phase 2). The protocol grows as methods are first used. → ADR-0001
- D20 (2026-12-18) Merchant product/sale endpoints are built in Phase 3; until then `scripts/seed.py` creates them.
- D21 (2026-12-18) `naive` also checks the per-customer limit, with the same race.
- D22 (2026-12-20) Health checks use their own Postgres pool (size 1), separate from the request pool, so a full
  request pool is not reported as Postgres being down. Pool saturation becomes a metric in Phase 9. Fix built in Phase 2.
- D23 (2026-12-20) Lazy expiry: correctness never depends on worker timing; the worker only returns stock. → ADR-0005
- D24 (2026-12-20) A hold's deadline is capped at the sale's `ends_at`. → ADR-0005
- D25 (2026-12-20) `waiting_room_enabled: true` is rejected (`422 WAITING_ROOM_UNAVAILABLE`) until Phase 8.
- D26 (2026-12-20) Workers poll about once a second and may run as several instances.
- D27 (2026-12-20) Every sale has an opening ledger entry; only the admin reset deletes ledger rows. → ADR-0005
- D28 (2026-12-23) `SALE_NOT_LIVE` is not stored as an idempotent outcome: a retry may succeed. → ADR-0003
- D29 (2026-12-23) `expiry_worker` deletes idempotency keys older than 24 h, about once a minute, in small batches. → ADR-0003
- D30 (2026-12-23) `idempotency_keys` has a `sale_id` column, for the admin reset and the I7 check. → ADR-0003
- D31 (2026-12-23, by Claude) If the sale is already `SOLD_OUT`, a new key is stored with that answer in one `INSERT`; kept
  because it measurably reduced the cost of storing rejections. → ADR-0003
- D32 (2026-12-23, by Claude) `locked_until` doubles as the lease's proof of ownership; the final transaction locks and checks
  the key before it changes anything. → ADR-0003
- D33 (2026-12-23, by Claude) Key cleanup runs in its own loop inside `expiry_worker`, 500 keys per transaction. → ADR-0003
- D34 (2026-12-23) A failed payment attempt keeps the order open and the hold in place until the hold expires. → ADR-0004
- D35 (2026-12-23) The provider order id lives on `orders`; `payments` has one row per attempt; a partial unique index allows
  one `CAPTURED` payment per order. → ADR-0004
- D36 (only about trying a real gateway by hand) dropped, see D51.
- D37 (2026-12-23, by Claude) A late payment gets a new reservation and the order points to it. Losing to contention answers `503`, so
  the provider repeats the event; it is never a reason to refund. → ADR-0004
- D38 (2026-12-23, by Claude) An order in `REFUND_REQUIRED` is final: later payments are marked for refund too, and checkout answers
  `409 ORDER_NOT_PAYABLE`. → ADR-0004
- D39 (2026-12-23, by Claude) Webhook for an unknown provider order → `404` and an error log; for a payment without any order → `2xx`,
  ignored. → ADR-0004
- D40 (2026-12-23, by Claude; changed by D54) Payment settings are checked where the provider is created (API start-up), not in `Settings`, so workers
  need no payment secrets.
- D41 (only about trying a real gateway by hand) dropped, see D51.

- D42 (2026-12-24; closed by D52) `appendfsync always` until Phase 7 can rebuild lost data; then choose with the measured numbers. → ADR-0002
- D43 (2026-12-24) For `redis_lua` only, Postgres counters and ledger follow through the stream, not in the webhook's transaction. → ADR-0002
- D44 (2026-12-24) The idempotency lease of `redis_lua` stays in Postgres (D2). It was measured; confirmed by D50. → ADR-0002
- D45 (2026-12-24, by Claude) `sales.stock_epoch` marks who owns a sale's stock and is part of every Redis key and event. → ADR-0002
- D46 (2026-12-24, by Claude) `warm` also refuses a sale with an idempotency key in progress or with a stored `201`. → ADR-0002
- D47 (2026-12-24, by Claude) For every strategy, an unpaid order is closed once its hold is `EXPIRED` or `RELEASED`, no longer by its deadline. → ADR-0004
- D48 (2026-12-24, by Claude) A sale that is not open stores no idempotency key under `redis_lua`. → ADR-0003
- D49 (2026-12-24, by Claude) Redis does not store the order id with a sold hold: a reservation has only one order, so "already sold" is enough. → ADR-0002

- D50 (2026-12-25, closed 2026-12-28) The `redis_lua` idempotency lease stays in Postgres. Without it a burst on three containers is up to 1.59 times as fast (ADR-0009). It stays because
  the rebuild of Redis depends on it: the stored `201` is the proof of a reservation that Redis and the stream may have lost. → ADR-0002, 0009
- D51 (2026-12-26) Payments use a mock gateway; a real provider is out of scope.
- D52 (2026-12-25) `appendfsync always` for good (closes D42); `everysec` stays available as a setting. → ADR-0002
- D53 (2026-12-25) Only the reconciler may rebuild stock in Redis: paused sale, new epoch, every promise subtracted. It repairs by itself, but never
  an oversold sale and never under `naive` or `local_lock`. → ADR-0006
- D54 (2026-12-25) The reconciler asks the provider, so it gets its address (changes D40). Secrets come only from `.env` and never reach a log.
- D55 (2026-12-25) Drift is counted in `drift_reports`, the log and the admin answer; the Prometheus metric comes in Phase 9.

- D56 (2026-12-25, by Claude) A rebuild asks the provider about the sale's open orders. A paid hold that is overdue counts as sold only while units are left;
  otherwise its payment is a late one. → ADR-0006
- D57 (2026-12-25, by Claude) A rebuild deletes every older stock of the sale in Redis, not only the last one: an earlier rebuild may have died half-way. → ADR-0006
- D58 (2026-12-25, by Claude) `orders.review_reason` marks an order for a person after 48 h. It is still paid normally if the money arrives after all. → ADR-0006
- D59 (2026-12-25, by Claude) Logged exceptions no longer contain local variables: these included payment secrets.
- D60 (2026-12-25, by Claude) A sale is reconciled until 24 h (`IDEMPOTENCY_RETENTION_HOURS`) after its end.

- D61 (2026-12-25) Merchants are kept apart by a filter in the session and by tests, not by row-level security. → ADR-0008
- D62 (2026-12-25) Only the merchant API counts for the rate limit, and without Redis it lets requests through. → ADR-0008
- D63 (2026-12-25) `X-Customer-Id` stays unverified, and buyer endpoints have no rate limit: known limits, stated openly. → ADR-0007
- D64 (2026-12-25) The API signs the admission token, not the admitter, and tickets carry their place. → ADR-0007
- D65 (2026-12-25) PyJWT and `nginx:1.30-alpine`; `ADMISSION_SECRET` without a default. → ADR-0007
- D66 (2026-12-25) The sold-out fast path is the poll; a reserve still looks its key up first. → ADR-0007
- D67 (2026-12-25) Three containers are an extra (`make scale`), not the default. → ADR-0008
- D68 (2026-12-25, by Claude) `least_conn` instead of taking turns, so a frozen container gets few requests. → ADR-0008
- D69 (2026-12-25, by Claude) Postgres ends a transaction of the API that pauses for 5 s: a frozen container must not keep row locks. → ADR-0008
- D70 (2026-12-25, by Claude) An expired token may take over a crashed `redis_lua` request only if Redis knows its reservation. → ADR-0007
- D71 (2026-12-25, by Claude) 35 s without admission after a lost queue: 30 s for the polls, 5 s for a clock that is corrected. → ADR-0007

Phase 9 notes (small, reversible; no ADR):
- nginx needs `resolver_timeout 1s`: with the default it keeps old addresses for 30 s after a failed lookup, and healthy containers get no requests (ADR-0008).
- What nginx logs is decided by the path (`map $uri $logged`), not in a location: a refused or failed poll is answered from another location, and tickets got into the log.
- A change of `app/`, `workers/`, `infra/` or `benchmark/` after a measurement makes the numbers old: `report.py --check` names it. Measure everything again, never single runs.
- Result files stay in the repo, also the older `bench-*.json`; the report uses the newest complete one.

Phase 8 notes (small, reversible; no ADR):
- On the owner's laptop (WSL) the wall clock jumps about 1.3 s forward every 30 s, because the monotonic clock runs too slow. Tests about rates must use Redis's clock.
  Durations measured there are too short, by an amount that changes: about 4% in Phase 8, 9.3% on 2026-12-26. `CLOCK_MONOTONIC_RAW` is right
  (compared with the clock of Windows); Python's `monotonic()` and `perf_counter()` are not.
- `tests/integration/test_nginx.py` starts its own nginx containers, so `make test` needs Docker (it needed it already for `make up`).
- After a change of `infra/nginx/nginx.conf`, a running nginx container must be recreated.
- `make test` while three containers are under load can run out of Postgres connections.

Phase 7 notes (small, reversible; no ADR):
- Outcomes of a check: `OK`, `REPAIRED`, `REPORTED`, `DISMISSED` (false alarm), `RESUMED`, `UNFINISHED` (stays paused, next round), `BUSY`, `SKIPPED`, `UNAVAILABLE`.
- The reconciler uses two Postgres connections; one holds the advisory lock of the sale and also does the writes.
- The host ports in `docker-compose.yml` are variables, for the chaos stack. The defaults are unchanged. `api_b` exists only in the profile `chaos`.
- An event that cannot be applied stops `stream_persister` (ADR-0002); the reconciler logs the growing backlog. Tests that start a real persister need an
  empty Redis (fixture `redis`), or it finds the events of other tests.
- Orders become due for a question 60 s after they were made: tests about polling must first put other tests' orders aside.

Phase 6 notes (small, reversible; no ADR):
- `make seed` alone gives a sale no stock in Redis: with `redis_lua`, reset it once (`make burst` does). Until then it answers `503`.
- The admin report and `benchmark.invariant` add check **R1** (Redis = Postgres, nothing waiting) for sales whose stock is in Redis.
- `stream_persister` runs with every strategy, so a change of strategy leaves no events behind. More than one is only a standby.
- Tests need Redis database numbers of their own (`TEST_PART` keeps them apart); a test's Redis database is emptied, never the dev one (0).
- Tests with real deadlines need a wide spread (±200 ms): a loaded machine wakes tasks late.

Phase 5 notes (small, reversible; no ADR):
- Tests replace the provider: `tests/payments.py` has a controllable fake and runs the real mock service in the same process.
- `uv run pytest -s tests/integration/test_journey.py` prints a JOURNEY line per strategy with what happened.
  The expiry worker runs there as its own process; `local_lock` is expected to lose returned units (I2 and I5 fail). Never let a test's
  expiry share the API's lock: that hides it.
- `commit_sale` without an order makes I4 fail, on purpose; tests that call it directly check only the stock invariants.
- `optimistic` under heavy contention can take longer than a very short hold, so checkout then answers `410`. No money is taken.
- `processed_webhooks` is never cleaned up yet. Asking the provider about a payment whose webhook never came is not built.

Phase 4 notes (small, reversible; no ADR):
- PostgreSQL's locking matched the plan (step 41), so no design decision had to change.
- The lease length (30 s) is a constant (`LEASE` in `app/services/idempotency.py`). Provider calls take at most 2 × `PAYMENT_TIMEOUT_S`.
- Duplicate-request tests use a customer limit above 1; with a limit of 1 the limit hides a broken key check.
- `make burst ARGS="--duplicates 3"` sends every request three times at once.

Phase 3 notes (small, reversible; no ADR):
- `make seed` prints the API key once; `uv run python -m scripts.seed --rotate-key` replaces a lost one.
- `expire_due` handles one sale per call, so one damaged sale cannot stop expiry for the others.
- `make burst STRATEGY=…` restarts the workers too: all containers must run the same strategy.

Phase 2 notes (small, reversible; no ADR):
- `RESERVATION_CONFLICT` (409) carries `"retryable": true`. Phase 4 must not store it as a final outcome.
- Lost attempts and retries are counted in the strategy and shown in the admin invariants response (`runtime`) until
  Phase 9 adds metrics. With several replicas they cover only the replica that answered.
- Each API container uses `DB_POOL_SIZE + 1` Postgres connections (the extra one is the health pool, D22).
- New concurrency tests must hold a lock to force the overlap; firing many requests at once can pass on broken code.

Phase 1 notes (small, reversible; no ADR):
- I1/I2 compare the counters with the `reservations` rows: a lost update leaves an `inventory` row that still adds up. One implementation: `app/services/invariants.py`. Checks not built yet report `not_checked`.
- `DB_POOL_SIZE` (default 20, no overflow) caps concurrent transactions per API container; the burst prints the server's value, because results depend on it.
- Tests use their own databases (`flashguard_test`, `flashguard_test_migrations`), recreated each run.
- `/admin` routes are mounted only when `ADMIN_TOKEN` is set.

Phase 0 notes (small, reversible; no ADR):
- Tests run on the host (WSL) against Compose's published ports (127.0.0.1:5432/6379/8000); CI uses service containers on the same ports.
- Unhandled exceptions become the 500 problem+json inside `RequestContextMiddleware`, not a FastAPI `Exception` handler, so the 500 keeps `X-Request-ID`.
- Problem `type` = `urn:flashguard:problem:<CODE>`. Ruff excludes `*.md` (ruff 0.17 would reformat code blocks in docs).

## 12. Open questions
- None. A design in which `redis_lua` needs no Postgres transaction for refused buyers would be a new phase (ADR-0009).

## graphify

This project has a knowledge graph at graphify-out/ with god nodes, community structure, and cross-file relationships.

Rules:
- When graphify-out/graph.json exists, use the graph before your first grep, search or source-file read for a codebase question, and put this rule in every subagent prompt that explores code. For a precise structural lookup, run a terse `file:line` command — `graphify def NAME`, `graphify callers NAME` / `graphify callees NAME` (add `--depth 3` for callers of callers), `graphify chain FROM TO`, `graphify importers FILE`, `graphify tests NAME`, or `graphify outline FILE`; `callers` already cross-checks with rg, so do not grep again to confirm. Use `graphify query "<question>"` for a broad question about how a feature spans files. Read raw files only for the lines these commands point to. Use `graphify path "<A>" "<B>"` for relationships and `graphify explain "<concept>"` for focused concepts. When the answer is under a Markdown heading, `graphify section "<heading>"` prints that section's text, so the .md need not be opened. These return a scoped subgraph, usually much smaller than GRAPH_REPORT.md or raw grep output.
- If graphify-out/wiki/index.md exists, use it for broad navigation instead of raw source browsing.
- Read graphify-out/GRAPH_REPORT.md only for broad architecture review or when query/path/explain do not surface enough context.
- After modifying code, run `graphify update .` to keep the graph current (AST-only, no API cost).
- A committed graphify-out/graph.json is rewritten whole on every build, so a large diff to it in a pull request is expected. Do not flag it as churn or suggest skipping the graph rebuild or its hooks.
