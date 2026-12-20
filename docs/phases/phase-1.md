# Phase 1 — Domain model + naive strategy + proof of the bug (plan)

Status: **complete; merged into `main` (PR #2), CI green (confirmed 2026-12-20).** Source: `docs/plan.md` §11 Phase 1. Rules: `CLAUDE.md`.

Goal: reproduce the oversell bug on demand through the real API, and have a checker that names it.

## The point that shapes this phase: what "oversold" looks like
The obvious checks on the `inventory` row cannot see the naive bug:
- `sold ≤ total_units` (I1 as written) is trivially true: nothing is sold until payments exist (Phase 5).
- Naive writes back values it computed in Python: `SET available = <read> - q, held = <read> + q`. Two
  racing buyers both read 1 and both write 0. One update is lost, so the row still adds up (I2 passes)
  while **two** reservations exist for one unit.

So the checker compares the counters with the `reservations` rows:
- **I1:** `units in HELD + CONFIRMED reservations ≤ total_units` (and `sold ≤ total_units`). Excess = oversold units.
- **I2:** the row adds up **and** `held` / `sold` equal the HELD / CONFIRMED units in `reservations`.

Naive must write absolute values. With `SET available = available - q`, Postgres re-reads the row after
waiting for its lock and the `CHECK (available >= 0)` rejects the extra buyers: errors, not oversells
([PostgreSQL 16, Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html)).

## Scope
In: five tables, strategy interface + factory + `naive`, reserve endpoint, seed, burst, invariant checker,
admin reset/invariants, health-probe log levels (D18).

Not in (and where it lands): other strategies (2) · release, expiry, ledger/I5, scheduler, SOLD_OUT ↔ LIVE (3) ·
`Idempotency-Key`/I7 (4) · orders/I4 (5) · merchant endpoints for products and sales (3; the seed creates them for now).

## Files
| File | Purpose |
|---|---|
| `app/db/models/{tenant,product,sale,inventory,reservation}.py`, `models/__init__.py` | Models per plan §6; CHECKs, FKs, unique (tenant_id, sku), indexes (status, expires_at) and (sale_id, customer_id) |
| `migrations/versions/<rev>_domain_tables.py` | One revision with a working downgrade |
| `migrations/env.py` | Accept a URL override (for the test database); stop `fileConfig` disabling existing loggers |
| `app/strategies/{base,naive,factory}.py` | Protocol, `ReserveCommand`, result types; `naive`; selection by `INVENTORY_STRATEGY` |
| `app/services/reservations.py` | Load sale, check it is LIVE and inside its time window, run the strategy in one transaction, map results to errors |
| `app/services/invariants.py` | The only implementation of the checks: one query for the numbers + a pure function that evaluates them |
| `app/services/sales.py` | Reset a sale: delete its reservations, restore counters, set LIVE |
| `app/schemas/{reservations,admin}.py` | Request/response models |
| `app/api/v1/reservations.py`, `app/api/admin.py`, `app/api/deps.py`, `app/main.py` | Thin routes and wiring |
| `app/core/security.py` | API key hash (SHA-256), constant-time admin token check |
| `app/core/logging.py` | D18: `/healthz`, `/readyz` request line at DEBUG when OK, WARNING when failing |
| `app/config.py`, `.env.example`, `docker-compose.yml` | `INVENTORY_STRATEGY`, `NAIVE_RACE_DELAY_MS` (default 0), `ADMIN_TOKEN`, `DB_POOL_SIZE` |
| `scripts/seed.py` | Tenant, product, LIVE sale with 100 units, inventory; fixed IDs, safe to re-run |
| `benchmark/burst.py` | Reset → 2,000 concurrent reserves (distinct customers) → counts by outcome → invariants |
| `benchmark/invariant.py` | CLI over `app/services/invariants.py`, straight to Postgres; exits 1 on violation |
| `Makefile`, `pyproject.toml` | `seed`, `burst`; mypy also covers `benchmark/` and `scripts/` |
| `tests/` | See below |
| `docs/decisions/0001-inventory-strategy-pattern.md`, `CLAUDE.md` | ADR and status |

No new dependencies.

## API
- `POST /v1/sales/{id}/reservations`, header `X-Customer-Id`, body `{"quantity": 1}` → `201` hold with `expires_at`.
  Errors: `404 SALE_NOT_FOUND`, `409 SALE_NOT_LIVE`, `409 SOLD_OUT`, `409 CUSTOMER_LIMIT_REACHED`, `422`.
- `GET /admin/sales/{id}/invariants` → strategy, counters, reserved units, oversold units, pass/fail per invariant.
  I4, I5, I7 are reported as `not_checked`, never as passing.
- `POST /admin/sales/{id}/reset`. Admin routes need `X-Admin-Token`; if `ADMIN_TOKEN` is unset they are not mounted.

## Decisions
1. **The service owns the transaction; strategies receive the session** (ADR-0001). The sketch in plan §7 has no session
   argument, but Phase 4 needs the idempotency row and the reservation in one transaction. Rejected: each strategy
   opens its own transaction. Consequence: `local_lock` (Phase 2) must hold its lock until after commit, so it will
   need a small hook around the transaction.
2. **The protocol starts with `warm` and `reserve`.** `release`, `commit_sale`, `expire_due` join when first used.
   Rejected: stubs raising `NotImplementedError`.
3. **Naive also checks the per-customer limit, with the same race.** Otherwise one buyer could break I6 without any
   concurrency. The atomic version is Phase 2.
4. **Statuses are text + CHECK**, not Postgres enums, which are awkward to change in migrations.
5. **Tests use their own database** (`flashguard_test`, created and migrated by the test setup on the same Postgres),
   so they never touch seeded or burst data. Rejected: sharing the dev database.
6. **Connection pool of 20, no overflow, configurable.** It caps how many requests race at once inside one API
   container, and leaves room for 3 replicas under Postgres's default limit of 100 connections.

## Tests
- Concurrency: many sessions, race delay on → naive **does** oversell and the checker reports I1 and I2 failed.
- Control: the same requests one at a time → no violation. This shows concurrency is the cause.
- Integration: reserve success and each error code; admin auth and reset; migration up/down; models match the migration.
- Unit: invariant evaluation (including the "row adds up but oversold" case), factory, log levels for probes.

## Risks
| Risk | Mitigation |
|---|---|
| Burst does not oversell with no delay (outcome: it oversold in all 3 runs, delay never needed) | Run with delay 0 first and report what happens; turn the delay on only if needed, and say so in the output |
| 2,000 sockets hit the open-file limit in WSL, or the client becomes the bottleneck | Burst raises its soft limit and counts connection errors separately, never as "sold out" |
| Requests time out waiting for a pooled connection | Reported as errors by status code; tune the pool only from measured results |

## Done when
- `make up migrate seed burst` (100 units, 2,000 requests) shows oversells for `naive`, and the checker names the violated invariants.
- `make lint typecheck test` pass locally; CI is green after the owner pushes.
