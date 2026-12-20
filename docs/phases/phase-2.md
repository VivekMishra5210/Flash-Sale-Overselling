# Phase 2 — Correct DB strategies + concurrency test suite (plan)

Status: **approved and built 2026-12-20; local checks pass; waiting for CI green after push.** Source: `docs/plan.md` §7 and §11 Phase 2. Rules: `CLAUDE.md`.

Goal: four strategies that do not oversell on one API replica, and a test suite that proves it repeatedly.

## The point that shapes this phase: where the per-customer limit is checked
Taking stock safely is the easy half. The limit (I6) is a sum over `reservations`, a different table from the
counter, so it is only safe if it is read **after** the transaction has secured the `inventory` row. Under READ
COMMITTED every statement gets a new snapshot, so a separate, later statement sees what the previous buyer
committed ([PostgreSQL 16, Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html)).

Two designs that look right are not. Both were tried on PostgreSQL 16.16 in a throwaway container (2026-12-20):

| Tempting design | What happened |
|---|---|
| `atomic` with the limit as a subquery in the `UPDATE`'s `WHERE` | One customer with a limit of 1 got **2** units. After waiting for the lock, Postgres re-checks the `inventory` row, but the subquery still sees the old `reservations` snapshot |
| `optimistic` retrying directly in the same transaction | The losing `UPDATE` matched 0 rows but **kept the row lock**. It would sleep between retries while blocking everyone: a pessimistic lock with extra steps |

The second result corrects ADR-0001, which says retrying inside one transaction simply works.

## How each strategy works
| Strategy | Steps inside the service's transaction |
|---|---|
| `local_lock` | Take the sale's `asyncio.Lock` → run the **same code as `naive`** → commit → release the lock |
| `pessimistic` | `SELECT … FOR UPDATE` the inventory row → sum the customer's units → check both → `UPDATE` → insert the hold |
| `atomic` | `UPDATE … SET available = available - :q … WHERE available >= :q RETURNING` (0 rows = sold out) → sum the customer's units → insert the hold. If over the limit, undo with a reverse `UPDATE` |
| `optimistic` | Read counters and `version` → **then** sum the customer's units → check both → savepoint → `UPDATE … WHERE version = :v`, also incrementing `version` → 0 rows: roll back to the savepoint, sleep with jitter, retry → insert the hold |

In `optimistic` the order matters: if the sum were read before `version`, another purchase by the same customer
could commit in between and go unnoticed.

## Owner additions (approved 2026-12-20)
1. Both traps above are regression tests. 2. ADR-0001 explains why the limit check is safe. 3. `make burst STRATEGY=…`;
the report shows version conflicts, retries and `RESERVATION_CONFLICT`, whose response says `"retryable": true`.
4. A test that `local_lock` still holds its lock after the commit. 5. One burst per strategy as a sanity check.

## Scope
In: the four strategies, atomic per-customer limit, concurrency suite, `make test-concurrency`, separate health
pool (D22).

Not in (and where it lands): SOLD_OUT ↔ LIVE, release, expiry, ledger (3) · idempotency (4) · 3-replica
`local_lock` demonstration (8) · retry, lock-wait and pool metrics (9). `docs/benchmarks.md` is not created yet.

## Files
| File | Purpose |
|---|---|
| `app/strategies/{local_lock,pessimistic,atomic,optimistic}.py` | One strategy each |
| `app/strategies/queries.py` | The two statements they share: sum a customer's active units, insert the hold |
| `app/strategies/base.py`, `naive.py` | Add `guard(sale_id)` to the protocol; `naive` uses the shared queries, behaviour unchanged |
| `app/strategies/factory.py`, `app/config.py`, `.env.example`, `docker-compose.yml` | New strategy names; `OPTIMISTIC_MAX_ATTEMPTS`, `OPTIMISTIC_BACKOFF_MS` |
| `app/services/reservations.py` | `async with strategy.guard(sale_id), session.begin():` |
| `app/db/session.py`, `app/main.py`, `app/api/deps.py`, `app/api/health.py` | Health engine: created, used by `/readyz`, disposed |
| `tests/concurrency/` | Shared helpers, the suite for the correct strategies, `local_lock` tests; the naive tests stay |
| `tests/unit/`, `tests/integration/test_health.py` | Factory, config, backoff, health pool |
| `benchmark/burst.py`, `app/api/admin.py`, `app/schemas/admin.py` | Retry counters from the server, `--expect-strategy` |
| `Makefile` | `burst STRATEGY=…`; `test-concurrency`: the concurrency suite 20 times, stopping at the first failure |
| `docs/decisions/0001-inventory-strategy-pattern.md`, `CLAUDE.md` | Record the hook and correct the retry note; commands, notes and status |

No new dependencies and no migration (`inventory.version` already exists).

## Decisions
1. **`guard()` hook for `local_lock`.** It returns an async context manager that the service enters *before* the
   transaction, so the lock is released only after the commit. Other strategies return an empty one. It also means
   buyers wait for the lock without holding a database connection. Rejected: locking inside `reserve()`, which
   releases before the commit, so the next buyer reads old stock.
2. **`local_lock` reuses the naive code.** The only difference is the lock, so when it oversells across replicas the
   cause is clear. Locks that nobody uses are dropped, so made-up sale IDs cannot fill memory.
3. **`atomic` undoes an over-limit decrement itself** instead of relying on the service to roll back. Phase 4
   commits the `409 CUSTOMER_LIMIT_REACHED` response in this same transaction, and a leftover decrement would be
   committed with it. Rejected: a savepoint on every request, which adds round trips to the common path.
4. **`optimistic` puts each attempt in a savepoint.** Rolling back to it releases the row lock
   ([PostgreSQL 16, Row-Level Locks](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-ROWS)); the probe confirmed it.
   Rejected: restarting the whole transaction from the service, which puts strategy details there and would redo
   the Phase 4 idempotency insert. Cost: a sleeping retry keeps its database connection.
5. **When `optimistic` runs out of attempts it returns `409 RESERVATION_CONFLICT`** (already in the API), even if
   units remain. Starting values: 10 attempts, random sleep up to 5 ms, doubling to a 100 ms cap. These are guesses to
   be tuned from burst results. Phase 4 must not store this response, because a retry can succeed.
6. **Health pool (D22):** size 1, no overflow, with SQLAlchemy's `pool_pre_ping`, so a connection left over from a
   Postgres restart is replaced instead of causing one false 503. Each container now uses `DB_POOL_SIZE + 1`
   connections; the sizing comments will say so.

## Tests
Real Postgres, one session per buyer, invariants checked after every scenario.
- **`pessimistic`, `atomic`, `optimistic`, and `local_lock` in one process:**
  - Many buyers, few units: exactly `total_units` reserved. For `optimistic`, never more, and exactly that number if
    nobody ran out of attempts.
  - One customer sending many requests at once never exceeds the limit (I6).
  - Mixed quantities: no oversell, and the counters match the reservations.
  - A rejected request changes nothing, **even if the caller commits** (protects decision 3).
- **Forced overlap (the three database strategies):** buyer A reserves and keeps the transaction open; buyer B must
  wait, then get the right answer after A commits. This does not depend on lucky timing.
- **`optimistic`:** a loser does not hold the row lock while it sleeps; running out of attempts gives `Conflict`.
- **`local_lock`:** two separate instances, standing in for two replicas, **do** oversell. The real 3-replica run is Phase 8.
- **Health:** with a request pool of 1 that is fully busy, `/readyz` returns 200; with Postgres down it still returns 503.

CI runs the suite once per push through the normal `pytest` step; the 20 repeats are a local command.

## Risks
| Risk | Mitigation |
|---|---|
| Tests pass because requests never really overlapped | Forced-overlap tests, plus the naive tests, which must keep overselling |
| `optimistic` rejects many buyers in a 2,000-request burst | Expected under heavy contention; report the count and tune only from measurements |
| `/readyz` can still time out in a burst: the API has one event loop, and a separate pool does not add CPU | Probe it during a burst and report the result; do not claim more than D22 fixes |
| A slow lock holder makes others wait up to the 30 s pool timeout, then get a 500 | Not expected at this load; the burst lists such errors separately |

## Done when
- `make test-concurrency` passes 20 runs in a row with no flake.
- `make burst` on one replica reports `VERDICT: correct` for all four new strategies, and `naive` still oversells.
- `/readyz` returns 200 while the request pool is full.
- `make lint typecheck test` pass locally; CI is green after the owner pushes.
