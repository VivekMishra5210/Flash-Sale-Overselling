# FlashGuard — CLAUDE.md

Full spec: `docs/plan.md` (single source of truth). This file is the short form; when in doubt, read the plan.

## 1. Project summary
FlashGuard is a multi-tenant flash-sale backend: merchants schedule limited-stock "drops", buyers queue,
reserve, pay, and get confirmed orders under extreme concurrency. It exists to prove, with measured
benchmarks, how to avoid overselling (the check-then-act race), and to handle expiring holds, retries,
duplicate payment webhooks, and Redis/worker crashes. Pluggable inventory strategies (naive → redis_lua)
run behind one interface so the same load test compares them. The owner builds it to learn and to defend it in interviews.

## 2. Current status
- **Current phase:** Phase 0 (Foundation), built 2026-12-17 on branch `phase-0-foundation`. Local checks pass
  (`make up`, `/readyz` 200, `make lint typecheck test`: 15 tests). Waiting for: owner commit + push, CI green, owner review.
- **Completed phases:** none (Phase 0 counts as complete once CI is green).
- **Next step:** owner pushes `phase-0-foundation` and confirms CI is green → owner approves Phase 1 plan → Claude builds Phase 1.
- Scope tiers: Core = Phases 0–6 · Stand-out = 7–9 · Stretch = 11.10 (only after Phase 9).

## 3. Stack (fixed: ask before adding anything)
Python 3.12 · uv (`pyproject.toml` + `uv.lock`) · FastAPI + Uvicorn · Pydantic v2 + pydantic-settings ·
PostgreSQL 16 · SQLAlchemy 2.0 async + asyncpg · Alembic · Redis 7 (`redis.asyncio`, Lua, Streams, sorted sets) ·
httpx · PyJWT (HS256) · PaymentProvider: mock service + Razorpay test mode · Locust + asyncio/httpx burst script ·
pytest + pytest-asyncio · ruff · mypy (strict on `app/`, `workers/`) · structlog · prometheus-client + Prometheus + Grafana ·
nginx · GitHub Actions · Docker Compose (profiles `core`, `observability`, `bench`).
Dev: WSL2 + Docker Desktop (WSL backend), repo inside the WSL filesystem. Uvicorn always `--workers 1`; scale via replicas.

## 4. Commands (run from WSL; `make help` lists them)
| Task | Command |
|---|---|
| Start / stop / logs (real since Phase 0) | `make up` · `make down` · `make logs` |
| Migrate (real) / seed (Phase 1+) | `make migrate` · `make seed` |
| Tests (real; need `make up`) / concurrency (Phase 2+) | `make test` · `make test-concurrency` |
| Lint / format / types (real) | `make lint` · `make fmt` · `make typecheck` |
| Burst (S1-style oversell check) | `make burst` |
| Benchmarks | `make bench` · `make bench-all` · `make report` (writes `docs/benchmarks.md`) |
| Chaos | `make chaos` |

## 5. Architecture map
Layering rule: **routes (thin) → services (business logic) → strategies / DB access.** No business logic in routes.
Every worker is a **separate process/container**, never a thread in the API.

- `app/main.py`: app factory, routers, lifespan · `app/config.py`: pydantic-settings (only config source)
- `app/core/`: problem+json errors, security (API key hash, admin token, JWT), structlog + request_id
- `app/db/`: async session, Redis client, SQLAlchemy models
- `app/schemas/`: Pydantic request/response models
- `app/api/`: deps, health, admin, `v1/` routes (products, sales, queue, reservations, orders, webhooks)
- `app/strategies/`: `InventoryStrategy` protocol (`base.py`), one file per strategy, `factory.py` (`INVENTORY_STRATEGY` env)
- `app/lua/`: `reserve.lua`, `release.lua`, `rate_limit.lua`
- `app/services/`: sales, reservations (hold state machine), checkout, ledger, idempotency, waiting_room, rate_limit, outbox, `payments/`
- `app/observability/metrics.py`: Prometheus metrics
- `workers/`: sale_scheduler, admitter, expiry_worker, stream_persister, outbox_relay, reconciler (+ `common.py` run loop)
- `mock_payment/`: separate FastAPI service with latency/failure/duplicate/delayed-webhook knobs
- `benchmark/`: burst, locustfile, scenarios, run_all, invariant, chaos, report, `results/`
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
- `local_lock`: per-sale `asyncio.Lock` in-process (needs `--workers 1`). Correct with 1 replica, **oversells with 3.**
- `pessimistic`: `SELECT … FOR UPDATE`. Correct; latency grows with contention.
- `atomic`: single conditional `UPDATE … WHERE available >= :q RETURNING`. Correct; strong baseline.
- `optimistic`: `version` check + bounded retries with jitter. Correct; degrades under hot contention.
- `redis_lua`: one Lua script checks sold-out flag + customer count, moves available→held, writes the reservation hash + holds sorted set, `XADD`s an event; Redis owns holds during the sale; `stream_persister` writes Postgres async. Correct; fastest; needs reconciliation.

The per-customer limit (I6) and the SOLD_OUT flip are done **inside the same atomic step** as the decrement (same DB tx or same Lua script).
Every strategy implements `expire_due()`; `expiry_worker` only calls it.

## 8. Conventions
- Type hints everywhere; mypy strict (`app/`, `workers/`); ruff clean.
- Async throughout; no blocking I/O in async code; no ORM lazy loading.
- Config only via env vars in `app/config.py`; document every variable in `.env.example`.
- Money = integer paise; time = UTC `timestamptz`; IDs = UUID4; `tenant_id` on tenant-owned tables from day one.
- Every inventory counter change happens in the same transaction as its ledger row (DB strategies).
- State change + outbox row in one transaction.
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
- Unsure about an external API (Razorpay, Redis, PostgreSQL locking)? Check official docs, cite them, don't guess.
- Write an ADR (`docs/decisions/NNNN-title.md`: context, decision, alternatives, consequences) for every significant decision.
- Keep this file current: phase, completed phases, decisions, open questions.

## 10. Hard rules: never
- Never run git commit, git push, or create/switch branches. The owner does all git operations. At the end of a phase, suggest a commit message and the list of files to commit.
- Never write code for a phase that hasn't been approved, and never start the next phase without the owner's confirmation.
- Never use SQLite, or fake/mock Postgres or Redis, in tests: always real Postgres + Redis. (Mocking the
  *payment provider* is expected: the `mock_payment` service and locally signed fake webhooks.)
- Never call real Razorpay from automated tests or CI; the tunnel (ngrok/cloudflared) is dev-only, for the manual E2E run.
- Never share one DB session across concurrent tasks in concurrency tests.
- Never hand-edit `docs/benchmarks.md`: it is generated by `benchmark/report.py`.
- Never fabricate, estimate, or round benchmark numbers, test outcomes, or README claims.
- Never add dependencies without asking.
- Never put business logic in route handlers.
- Never run workers as threads inside the API.
- Never use floats for money.
- Never guess Razorpay header/event names: verify against the official docs.

## 11. Decisions log (ADRs in `docs/decisions/`)
No ADR files written yet. Planned ADRs:
- 0001: Strategy pattern for inventory (pluggable strategies behind one interface)
- 0002: `redis_lua`: Redis owns hold state during a live sale; AOF durability trade-off (with measured data)
- 0003: Idempotency design (two modes, lease + takeover)
- 0004: Late-payment handling

Owner decisions (2026-12-17), already reflected in `docs/plan.md`:
- D1 Idempotency keys scoped by (tenant_id, customer_id, key).
- D2 DB-strategy reserve: idempotency row in the same tx as the reservation, no IN_PROGRESS. `redis_lua` reserve and all checkouts: IN_PROGRESS with a ~30s lease (`locked_until`), takeover after expiry. → ADR-0003
- D3 `redis_lua`: Redis owns holds during a live sale (reservation hash + holds zset by expires_at, written by Lua). Expiry is `strategy.expire_due()`. Checkout upserts the reservation into Postgres by reservation_id. → ADR-0002
- D4 Customer refunds out of scope; `REFUND_REQUIRED` orders take no stock and have no ledger entry; `REFUNDED` removed from ledger event types and order statuses (`REFUND_REQUIRED` kept).
- D5 `tenant_id` added to `inventory`, `payments`, `inventory_ledger`.
- D6 `sales.waiting_room_enabled` (default false) and `sales.admit_rate_per_sec`.
- D7 Reserve path sets SOLD_OUT in the same atomic step; release/expiry flip back to LIVE. Reject `starts_at < now + 10s`; warm immediately if < 60s away.
- D8 Late-payment re-reserve respects `per_customer_limit`; ENDED sale → straight to `REFUND_REQUIRED`. → ADR-0004
- D9 Tunnel (ngrok/cloudflared) dev-only for the manual Razorpay E2E; automated tests sign fake webhooks locally.
- D10 Dev env: WSL2 + Docker Desktop (WSL backend), repo in the WSL filesystem; keep `make`.
- D11 Uvicorn pinned to `--workers 1`; scale only through container replicas.
- D12 Plan stays at `docs/plan.md`.
- D13 Owner creates the GitHub remote before Phase 0 ends.
- D14 Benchmarks: S1 all strategies; S2 only atomic/pessimistic/redis_lua, users = measured machine max; S3 local_lock + correct; S4 correct only. Record machine specs.

- D15 (2026-12-18) `redis_lua` SOLD_OUT: Lua sets the Redis flag; `sales.status` catches up via `stream_persister`; reconciler fixes drift. `GET /v1/sales/{id}` status may briefly lag during a live sale. → ADR-0002
- D16 (2026-12-18) Idempotency response is saved on the key row in the same tx as the state change, before commit. Final outcomes (2xx, business 4xx like `409 SOLD_OUT`) are stored and replayed; validation/422 reuse/409 in-progress/429/403/5xx are not (approved 2026-12-18). Checkout is safe to re-run: an existing order for the reservation (`orders.reservation_id` UNIQUE) and its provider order are reused, never recreated; a deterministic idempotency reference is passed to the provider where supported. → ADR-0003

Phase 0 notes (small, reversible; no ADR):
- Tests run on the host (WSL) against Compose's published ports (127.0.0.1:5432/6379/8000); CI uses service containers on the same ports.
- Unhandled exceptions become the 500 problem+json inside `RequestContextMiddleware`, not a FastAPI `Exception` handler, so the 500 keeps `X-Request-ID`.
- Problem `type` = `urn:flashguard:problem:<CODE>`. Ruff excludes `*.md` (ruff 0.17 would reformat code blocks in docs).
- SQLAlchemy resolved to 2.1.x (2.0-style API unchanged); owner to confirm or ask for a `<2.1` pin.

## 12. Open questions
- Keep SQLAlchemy 2.1.x, or pin to 2.0.x to match the stack table wording?
