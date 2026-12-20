# Phase 3 — Reservation lifecycle + ledger (plan)

Status: **approved and built 2026-12-20; local checks pass; waiting for CI green after push.** Source: `docs/plan.md` §6, §8.1, §8.3, §9, §11 Phase 3. Rules: `CLAUDE.md`.

Goal: holds end. A buyer can release one, a worker expires the rest, stock returns exactly once, and an append-only
ledger proves every counter change. Merchants can create sales, and sales start and end by themselves.

## Owner additions (approved 2026-12-20); where they differ from the text below, these win
1. Lazy expiry: anything that reads a hold treats `expires_at <= now()` as expired; the worker only returns stock. Only
   the database clock is used, so `expire_due` takes no `now` and tests move deadlines instead.
2. Conditional status changes, and a test of release against expiry on the same hold.
3. Opening ledger entry per sale; reset writes a new one. Existing sales: the migration writes one entry with their
   current counters.
4. Several instances of each worker are safe (tested with two real processes); SIGTERM finishes the current batch.
5. API keys are stored only as SHA-256 hashes; the seeded key is printed once.
6. A deadlock test with reserve, release and expiry under load.

Changed while building: `expire_due` handles one sale per transaction, so one damaged sale cannot block the others.

## The point that shapes this phase: more than one kind of writer
Until now only "reserve" changed stock. Now release, expiry and the scheduler write too, and the workers are separate
processes. Four things break if that is ignored:

| Trap | Consequence | Design |
|---|---|---|
| `optimistic`: giving units back without incrementing `version` | A concurrent reserve does not notice and overwrites the returned units | Every give-back increments `version` |
| Release and expiry hit the same hold together | Units returned twice, so stock is created from nothing | `HELD → RELEASED/EXPIRED` happens under the reservation's row lock and only if it is still `HELD`; stock moves only if that succeeded |
| Transactions lock the same rows in different orders | Deadlocks | One order everywhere: **reservation → inventory → sale**, and several sales in `sale_id` order |
| `local_lock` protects only its own process | The expiry worker is another process: a reserve can overwrite the units it returned, **even with one API replica** | Not fixable without a shared lock. Shown by a test and documented |

The last row corrects `docs/plan.md`, which calls `local_lock` correct with one replica. That is true only while nothing
outside that process writes stock. A burst still passes, because it ends before any 300 s hold expires.

## How stock comes back
Release and expiry use **one shared implementation** for all five Postgres strategies; only `reserve` differs:
1. Mark the hold `RELEASED` or `EXPIRED`, only if it is `HELD`.
2. `UPDATE inventory SET available = available + :q, held = held - :q, version = version + 1`.
3. Insert the ledger row.
4. `UPDATE sales SET status = 'LIVE' WHERE status = 'SOLD_OUT'`. An `ENDED` sale therefore stays ended.

`expire_due(session, now, limit)` does this for a batch: due holds are claimed with `FOR NO KEY UPDATE SKIP LOCKED`, so two
workers never take the same hold, and a worker that dies rolls back and frees its batch. This is the weaker form of the
plan's `FOR UPDATE`: foreign-key checks on a reservation do not make the worker skip it
([PostgreSQL 16, Row-Level Locks](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-ROWS)).

On the way out, the reserve that takes `available` to 0 sets `SOLD_OUT` in the same transaction, only if the sale is `LIVE`.
Later buyers are then turned away without touching the inventory row.

## Scope
In: ledger and I5, release, expiry, sale lifecycle, two workers, merchant endpoints with `X-API-Key`.

Not in (and where it lands): `Idempotency-Key` (4) · checkout, `commit_sale`, `SOLD` ledger rows (5) · `redis_lua` (6) ·
rate limits, waiting room, tenant isolation tests for every endpoint (8) · worker metrics (9).

## API
- `DELETE /v1/reservations/{id}` (`X-Customer-Id`) → `204`. Already released or expired → `204`, so it is safe to repeat.
  Someone else's or unknown → `404 RESERVATION_NOT_FOUND`. Confirmed → `409 RESERVATION_NOT_RELEASABLE`.
- `POST /v1/products` → `201`; `409 SKU_ALREADY_EXISTS`. `GET /v1/products/{id}`.
- `POST /v1/sales` → `201`; `422 SALE_STARTS_TOO_SOON` under 10 s; under 60 s the sale starts as `WARMING`.
- `GET /v1/sales/{id}`, `GET /v1/sales/{id}/stats` (counters, reservations by status).
- Merchant endpoints: missing or wrong key → `401 INVALID_API_KEY`; another tenant's product or sale → `404`.

## Files
| File | Purpose |
|---|---|
| `app/db/models/ledger.py`, `migrations/versions/<rev>_inventory_ledger.py` | Table, indexes on sale and reservation, opening rows for existing sales, working downgrade |
| `app/strategies/postgres.py` | Base class for the five strategies: shared `release` and `expire_due` |
| `app/strategies/{base,queries,naive,local_lock,pessimistic,atomic,optimistic}.py` | `release` and `expire_due` join the protocol; every reserve writes its ledger row and the `SOLD_OUT` flip |
| `app/services/reservations.py` | Release; hold deadline (decision 2) |
| `app/services/{sales,products,ledger,invariants}.py` | Creation rules, transitions, stats, opening entry, I5; reset follows the lock order |
| `app/api/v1/{products,sales,reservations}.py`, `app/api/deps.py`, `app/schemas/{products,sales}.py`, `app/main.py` | Thin routes, API key → tenant |
| `workers/{common,expiry_worker,sale_scheduler}.py` | Run loop with clean shutdown; one thin file per worker |
| `app/config.py`, `.env.example`, `Dockerfile`, `docker-compose.yml`, `Makefile`, `pyproject.toml` | Intervals and batch size; two worker containers from the same image; `make burst STRATEGY=…` also restarts the workers; mypy strict on `workers/` |
| `scripts/seed.py`, `tests/` | Opening ledger row; see Tests |
| `docs/decisions/0005-hold-lifecycle-and-ledger.md`, `docs/plan.md`, `CLAUDE.md` | ADR (0002–0004 are already assigned), `local_lock` correction, status |

No new dependencies.

## Decisions
1. **The ledger starts with an opening entry** (`ADJUSTED`, +`total_units` available), written with the inventory row. The
   ledger alone then reproduces the counters. Rejected: adding `total_units` during replay, which hides a wrong
   starting stock. Sales that exist already get an opening row from the migration.
2. **A hold never outlives its sale:** `expires_at = min(now + hold TTL, ends_at)`. The plan expires remaining holds when a
   sale ends; this does it with no special case, and the buyer sees the real deadline. Rejected: the scheduler
   cutting holds short after promising a later time. Cost: a buyer in the last seconds gets only seconds to pay.
3. **The inventory row is created together with the sale**, so a sale without stock cannot exist. `WARMING` checks the row
   and calls `strategy.warm()`, which does nothing for Postgres strategies and loads Redis in Phase 6.
4. **The scheduler changes only `sales` rows.** Expiring holds in the same transaction would lock sale → reservation, the
   reverse of the order above.
5. **`waiting_room_enabled: true` is rejected** with `422 WAITING_ROOM_UNAVAILABLE` until Phase 8. Rejected: accepting it and
   silently running a sale without a queue.
6. **Workers poll** (default every 1 s; expiry in batches of 100, repeated until nothing is due). So a sale can start, and
   a hold can return, about 1 s late. Rejected: exact timers, which are lost when a worker restarts.
7. **Admin reset also clears the sale's ledger** and writes a new opening row. It is the only code that deletes ledger rows.

## Tests
Real Postgres. Time is passed in as `now`, so no test sleeps until a hold expires.
- **Integration:** reserve → expire → stock returns → another buyer gets the unit; the same with release; `SOLD_OUT ↔ LIVE`;
  every lifecycle step, including a scheduler that was down past `starts_at` or `ends_at`; every endpoint and error code.
- **Concurrency, for `pessimistic`, `atomic` and `optimistic`:** reserve, release and expiry mixed, then all invariants
  including I5, and `SOLD_OUT` exactly when `available` is 0.
- **Forced overlap:** release against expiry on one hold (returned once); two expiry workers; a give-back during an
  `optimistic` reserve; the last unit sold while another is released; a sale ending during a reserve stays `ENDED`.
- **Deadlocks:** two workers with holds across several sales while buyers reserve; any deadlock fails the test.
- **Evidence:** `naive` now also fails I5; `local_lock` loses units to a separate expiry process.
- **Workers:** a failing tick is logged and retried; SIGTERM finishes the current batch and exits.
- As in Phase 2, I put each trap's bug back to confirm a test catches it.

## Risks
| Risk | Mitigation |
|---|---|
| Each reserve now runs one more statement (two for the last unit) while holding the row lock | Run one burst per strategy again and report it; tune only from measurements |
| `naive` will probably oversell less, because `SOLD_OUT` turns buyers away earlier | Still required to oversell; Phase 2 and 3 burst numbers are not comparable |
| Workers start before `make migrate` has created the tables | The failed tick is logged and retried; no crash loop |
| Until the worker runs, an overdue hold still counts as held and towards the customer's limit | Intended: the units have not been returned yet. At most about 1 s |

## Done when
- Integration tests cover reserve → expire → stock returns, and replaying the ledger matches the counters (I5).
- `make test-concurrency` passes 20 runs in a row.
- With the real containers, a sale created through the API goes live, sells, expires its holds and ends by itself.
- `make burst` is correct for the four non-naive strategies, and `naive` still oversells.
- `make lint typecheck test` pass locally; CI is green after the owner pushes.
