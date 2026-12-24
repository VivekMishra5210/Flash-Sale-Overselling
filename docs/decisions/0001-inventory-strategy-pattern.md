# ADR-0001: Inventory strategies behind one interface; the service owns the transaction

Status: accepted (2026-12-18, Phase 1); amended 2026-12-20 (Phase 2): `guard()` hook, limit check, correction on
`optimistic` retries

## Context
The project compares several ways to take stock under concurrency (`naive` → `redis_lua`) with the same
API and the same load test. The reserve endpoint must not know which one is running. Later phases also need
other rows written atomically with the counter change: the ledger (Phase 3), the idempotency key with its
stored response (Phase 4) and the outbox (Phase 5).

## Decision
1. Every strategy implements the `InventoryStrategy` protocol (`app/strategies/base.py`).
   `INVENTORY_STRATEGY` selects one at startup through `app/strategies/factory.py`.
2. The **service** opens the transaction and passes its session in. A strategy never commits or rolls back.
3. Expected outcomes (`Reserved`, `SoldOut`, `CustomerLimitReached`, `Conflict`) are return values. The
   service turns them into HTTP errors, so strategies know nothing about HTTP.
4. The protocol only has the methods in use (`warm`, `reserve`, and `guard` since Phase 2). `release`, `commit_sale` and `expire_due`
   are added in the phases that first need them.

## Alternatives
- **Each strategy opens its own transaction.** Simpler for `local_lock` and `redis_lua`, but the idempotency
  row and the reservation could then commit separately, and a crash between them would break I7.
- **`if strategy == ...` branches in the service.** Mixes the algorithms and makes them hard to test alone.
- **Exceptions for sold out and similar.** These are normal results of a flash sale, not failures, and return
  types let mypy check that every case is handled.

## Consequences
- The transaction boundary is visible in one place (`app/services/reservations.py`).
- `local_lock` must keep its lock until **after** the commit; otherwise the next request reads stock that is
  not committed yet. The service therefore enters `strategy.guard(sale_id)` before the transaction and leaves it
  after the commit or rollback. Other strategies return an empty context manager.
- A strategy that answers "no" must leave the data unchanged even if the caller commits, because Phase 4 commits
  stored rejections. `atomic` gives the units back itself when the customer is over the limit.
- `redis_lua` (Phase 6) receives a session it does not need for the reservation itself. Accepted to keep one
  interface.

## Amendment (Phase 2): why the per-customer limit check is safe
The limit (I6) is a sum over `reservations`, but the strategies lock or compare a row in `inventory`. Two facts
make that work together:

1. **The inventory row is the serialization point.** Every purchase in a sale must write that one row, and Postgres
   lets only one open transaction at a time do so. Whoever holds the row lock is the only buyer who can be between
   "check" and "commit"; everyone else waits until that transaction ends.
2. **Under READ COMMITTED every statement gets a fresh snapshot**
   ([PostgreSQL docs](https://www.postgresql.org/docs/16/transaction-iso.html)). A `SELECT sum(...)` sent *after* the lock
   was obtained sees everything the previous holder committed, including this customer's other reservation.

So the order is always: secure the row, then count in a separate statement.

| Strategy | What secures the row | When the limit is counted |
|---|---|---|
| `pessimistic` | `SELECT ... FOR UPDATE` | after it |
| `atomic` | the conditional `UPDATE` itself | after it; over the limit → reverse `UPDATE` |
| `optimistic` | nothing until the `UPDATE`; `version` proves nobody wrote since it was read | after reading `version`, before the `UPDATE` |
| `local_lock` | the in-process lock, held past the commit | inside the lock |

### Rejected: the limit as a subquery in the atomic `UPDATE`
It looks better (one statement, "atomic") and is wrong. An `UPDATE` that waited re-checks its `WHERE` clause against the
new version of the **inventory** row only; the subquery on `reservations` still uses the snapshot from when the
statement started. Tried on PostgreSQL 16.16: one customer with a limit of 1 got 2 units. The same reasoning would
break under REPEATABLE READ, where the later `SELECT` would also use the old snapshot (Postgres would instead reject
the waiting `UPDATE` with a serialization error, and the caller would have to retry).

### Correction: `optimistic` retries need a savepoint
This ADR first said that retrying inside one transaction simply works. The data read is indeed fresh, but an `UPDATE`
that waited for another buyer and then matched 0 rows **keeps the row lock**. The loser would sleep while blocking
everyone. Each attempt therefore runs in a savepoint, and the pause starts only after `ROLLBACK TO SAVEPOINT`, which
releases the lock ([PostgreSQL docs](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-ROWS)).

- Rejected: restarting the whole transaction in the service. It moves strategy details into the service and would
  repeat the Phase 4 idempotency insert.
- Cost: a buyer who is pausing keeps a database connection, so many losers can fill the pool.

Regression tests: `tests/concurrency/test_correct_strategies.py`, `test_optimistic.py`, `test_local_lock.py`.

## Amendment (Phase 6): `redis_lua` is not undone by a rollback
"The service owns the transaction" covers only Postgres. What `redis_lua` changes in Redis stays, even if the caller rolls back. In its place, every
method can be repeated with the same reservation id and then finds its own earlier work. `in_redis` tells the services which kind they have. See ADR-0002.
