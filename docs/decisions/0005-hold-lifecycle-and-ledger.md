# ADR-0005: Hold lifecycle, lock order and the ledger's opening balance

Status: accepted (2026-12-20, Phase 3)

## Context
Until Phase 3 only "reserve" changed stock. Now a buyer can release a hold, a worker expires overdue ones and a
scheduler starts and ends sales, in separate processes. Stock must come back exactly once, transactions must not
deadlock, and the ledger must explain every counter change (I5).

## Decision
1. **A hold ends at `expires_at`, not when a worker notices.** Everything that reads holds treats `expires_at <= now()` as
   expired. The expiry worker only returns the stock, so a slow or dead worker means unsold units, never a wrong answer.
2. **Only the database clock is compared** (`now()`). Containers may disagree about the time. In Postgres `now()` is the
   start of the transaction, so one transaction never changes its mind about a hold.
3. **Conditional status changes decide who wins:** `UPDATE reservations ... WHERE status = 'HELD' ... RETURNING`. Stock moves only
   for the rows returned. The race is real even though release needs `expires_at > now()` and expiry the opposite: a
   release that started just before the deadline and an expiry that started just after it can both qualify.
4. **One lock order: reservation → inventory → sale** (since Phase 4 the idempotency key comes before these, ADR-0003). The scheduler locks only `sales` rows, and the admin reset follows
   the order too.
5. **One implementation of "give back" for all Postgres strategies** (`app/strategies/postgres.py`). Returning units needs no
   check, so one relative `UPDATE` is always right. It also increments `version`; otherwise a concurrent `optimistic`
   reserve would overwrite the returned units.
6. **`SOLD_OUT` and `LIVE` flip in the same transaction as the counters**, after the inventory row is locked, and only from the
   expected status. An `ENDED` sale therefore never comes back.
7. **The ledger starts with an opening entry** (`ADJUSTED`, +`total_units`) written with the inventory row. The migration gives
   existing sales one entry with their current counters. The admin reset clears the sale's ledger and writes a new entry.
8. **A hold never outlives its sale:** `expires_at = least(now() + hold TTL, ends_at)`.
9. **Expiry works on one sale per transaction** (`sales_with_due_holds`, then `expire_due(sale_id, limit)`), with
   `FOR NO KEY UPDATE SKIP LOCKED`, so several workers can run.

## Alternatives
- **Correctness through a fast worker.** Any pause of the worker would then change answers.
- **Adding `total_units` during ledger replay.** Hides a wrong starting stock, and the ledger would not stand alone.
- **Reconstructing old ledger rows in the migration.** That history was never recorded; it would be guessing.
- **One expiry batch across all sales.** One damaged sale would roll back everyone's batch, every time. Redis will also keep
  its holds per sale.
- **The scheduler expiring holds when it ends a sale.** Locks sale → reservation, against the order, and would break a
  deadline already promised to the buyer.

## Consequences
- **`local_lock` is not correct even with one API replica.** The expiry worker is another process, so a reserve can overwrite
  units it just returned. A test shows this. Only a lock shared by all processes would fix it.
- `naive` and `local_lock` can have fewer units in `held` than holds exist. Their give-back stops at 0; otherwise
  `CHECK (held >= 0)` would reject those expiries forever.
- An overdue hold stays in the `held` counter until the worker runs, so `held` can briefly exceed the valid holds.
- Phase 5 must re-check the customer limit when a payment arrives for an overdue hold, because the limit no longer counts it.
- A buyer in the last seconds of a sale gets only seconds to pay.
- Every reserve writes one more row while it holds the inventory lock.

Tests: `tests/concurrency/test_returning_stock.py`, `tests/integration/test_lifecycle.py`, `tests/integration/test_workers.py`.
