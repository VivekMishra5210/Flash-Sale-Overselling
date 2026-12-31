# ADR-0003: Idempotency: one transaction where possible, a lease where not

Status: accepted (2026-12-23, Phase 4)

## Context
A buyer whose connection drops does not know whether the reservation was made. Sending the request again must not create a
second hold (I7). Duplicates may overlap, the process may crash at any point, and some work (calling a payment provider,
writing to Redis) cannot be undone by a database transaction.

## Decision
A key is scoped per (tenant, customer, key) and stored with a hash of the request and, once final, the answer.

### Mode 1: same transaction (reserve, all Postgres strategies)
1. `INSERT` the key `ON CONFLICT DO NOTHING`, **before** any check on the sale, so a lost `201` is still replayed after the sale
   has sold out or ended.
2. Inserted: do the work, store the answer, commit everything together.
3. Not inserted: replay the stored answer, or `422 IDEMPOTENCY_KEY_REUSED` if the hash differs.

An overlapping duplicate waits inside its `INSERT` until the first transaction ends. After a commit it reads the stored answer;
after a rollback it owns the key and does the work.

### Mode 2: lease (checkout in Phase 5, `redis_lua` in Phase 6)
1. Commit the key as `IN_PROGRESS` with `locked_until = now() + 30 s`. Duplicates get `409 REQUEST_IN_PROGRESS` with `Retry-After`.
2. Do the work that cannot be rolled back. It must be safe to do twice.
3. In one final transaction: lock the key and check it is still ours, change the state, store the answer.

After the lease runs out, one duplicate takes over with a conditional `UPDATE`. After an error that is not a final answer, the
owner deletes its key so the client can retry at once.

**A late owner cannot do damage.** `locked_until` doubles as proof of ownership: a takeover needs the old value to be in the past
and sets a later one, so the late owner's remembered value no longer matches. The check comes first and locks the row, so
nobody can take over between the check and the commit. An owner whose lease ran out without a takeover may still finish.

### What is stored
| Stored and replayed | Not stored: the same key may succeed later |
|---|---|
| `201`, `SOLD_OUT`, `CUSTOMER_LIMIT_REACHED` | `SALE_NOT_LIVE`, `RESERVATION_CONFLICT`, `REQUEST_IN_PROGRESS`, `404`, `422`, `5xx` |

In code, a stored "no" is a `Rejection`; any other `AppError` rolls the key back. Forgetting to choose therefore means "not
stored", the safer mistake. A replay is the original answer, not the current state, and carries `Idempotency-Replayed: true`. Only
`request_id` is that of the new request.

### Smaller decisions
- The hash covers method, path and the **validated** body, so spacing or leaving out a default is not a different request.
- **Lock order: key → reservation → inventory → sale** (extends ADR-0005).
- If the sale is already `SOLD_OUT`, a new key is stored together with that answer in one `INSERT`. Most requests of a flash sale end
  like this.
- `expiry_worker` deletes keys older than 24 h in batches of 500, in a loop of its own, so neither job can stop the other. It
  never deletes a live lease and skips locked rows. Late cleanup only means longer memory.
- `sale_id` on the key row lets the admin reset delete a sale's keys and lets I7 find them.

## What PostgreSQL guarantees
Tested without our code in `tests/concurrency/test_postgres_locking.py` on PostgreSQL 16, under READ COMMITTED. The results matched the
documentation ([Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html),
[unique checks](https://www.postgresql.org/docs/16/index-unique-checks.html)), so the design did not change:
- a duplicate `INSERT` waits, does not raise an error, and the next statement sees the committed answer;
- after a rollback exactly one of the waiting duplicates gets the key;
- a row can be deleted between the failed `INSERT` and the read, so "no row" is handled (`409 REQUEST_IN_PROGRESS`);
- of several takeovers waiting for one row, one matches: the others re-check `WHERE` against the renewed lease.

## Alternatives
- **Redis `SET NX` for the key.** Fast, but the key and the hold could then commit separately; a crash between them breaks I7.
- **The lease for everything.** One mode instead of two, but reserve would need two commits, and a crash would block the buyer for up
  to 30 s. A single transaction has neither problem.
- **One long transaction around the provider call.** Holds a connection and row locks while waiting for someone else's server, and
  still cannot undo the call.
- **A separate random owner token.** Works too, but needs another column to do what `locked_until` already does.
- **A unique constraint on `reservations`.** Prevents the second hold, but cannot replay a rejection or detect a reused key.

## Consequences
- Every reserve, including a rejected one, now writes and commits. In bursts of 2,000 buyers this took 14% to 46% longer, depending on the strategy ([measured](../experiments.md#what-idempotency-costs)).
- Waiting duplicates each occupy a database connection for as long as the first request runs.
- A buyer who was told `SOLD_OUT` needs a **new** key to try again after stock returns.
- Mode 2 has no endpoint yet. Phase 5 must make checkout safe to repeat, because a takeover repeats step 2.
- I7 can only partly be read from data (each stored `201` names its own reservation). The rest is proven by tests and by
  `make burst ARGS="--duplicates 3"`.

Tests: `tests/concurrency/test_idempotency.py`, `test_idempotency_lease.py`, `test_postgres_locking.py`,
`tests/integration/test_idempotency.py`, `test_workers.py`.

## Amendment (Phase 6): the lease for `redis_lua` reserve
- The key row also stores `reservation_id`, chosen before Redis is called. A takeover continues with the same id.
- After an error the lease is ended but the row stays. Deleting it, as checkout does, would lose the id, and a retry could take a second unit.
- No key is saved for a sale that is not open: a saved key tells `warm` that units may be gone.
- The "already sold out" shortcut asks Redis, not `sales.status`, which may lag. See ADR-0002.
