# ADR-0002: `redis_lua`: Redis owns the stock, Postgres follows

Status: accepted (2026-12-24, Phase 6). Amends ADR-0001. Builds on ADR-0003, 0004 and 0005.

## Context
With the Postgres strategies, one transaction covers stock, reservation, ledger and idempotency key. `redis_lua` moves the stock into Redis.
Two stores have no shared transaction: a process can die after the one has changed and before the other has. The question is therefore not
how to avoid that, but how every such state ends up correct.

## Decision
1. **Redis decides, always first.** Reserve, release, expiry and sale are Lua scripts; Redis runs one at a time. Postgres never decides about
   this stock.
2. **Every script can be repeated.** It looks at the reservation first and returns the earlier result.
3. **The stock change and its event are written by the same script** (`XADD` to the stream `fg:events`).
4. **Only `stream_persister` moves the counters and the ledger in Postgres**, in stream order, each event once.

### Reserve
The reservation id is chosen and saved with the idempotency lease **before** Redis is called. After a crash or a timeout the retry reads the same id, so
Redis finds the reservation instead of making a second one. On an error the lease ends at once, but its row and id stay (`expire_lease`).
Redis keeps finished reservations until `ends_at` + key retention + 24 h, longer than any key can be repeated.

### Payment
The webhook's transaction asks Redis to sell the hold, then writes payment, order, reservation and outbox event, then commits; only then does the
provider get its `2xx`. If the commit fails, Redis says "sold" and Postgres knows nothing. This is the one state that needs somebody else to repair it:
- The provider delivers the event again. Redis answers "already sold", which counts as a yes, and the order is finished. This is
  logged (`interrupted_payment_resumed`) and counted (`resumed_payments`).
- Until then nothing may close the order. `fail_unpaid_orders` closes one only if its reservation is `EXPIRED` or `RELEASED`, **and** Redis, asked while the
  order row is locked, has sold it nothing.
- A late payment gets a new reservation whose id is computed from the order id, and one script reserves and sells it. A repeat finds the same
  one, even after the sale has ended.
- `CONFIRMED` is written only by the transaction that records the money, so I4 holds at every moment. The admin report counts the open cases
  (`interrupted_payments`).

### One persister at a time
Suppose A releases the last unit and B takes it. Applied the other way round, `available` would become −1. So one persister works and the others stand by:
`pg_try_advisory_xact_lock` in the **same transaction** as the writes. A persister that was paused and replaced has lost its connection, and with it both the lock and
the ability to commit.

- All instances share one consumer name and first read what is not acknowledged. So the next one continues where a dead one stopped.
- `XACK` comes after the commit. A batch that is read twice changes nothing: a unique index on `inventory_ledger (reservation_id, event_type)` takes
  each event once, and the counters move only by the rows really inserted.
- The stream is trimmed up to the oldest entry that is not acknowledged, computed in Redis. Never `MAXLEN`, which can drop unread entries.
- An event that cannot be applied stops the persister, with errors in the log. Skipping it would make every later number wrong.

### Who owns a sale: `sales.stock_epoch`
A random id, set when the stock is put into Redis; empty means Postgres owns it. It is part of every key name and event.
- Postgres strategies skip such sales in expiry, release and payment, and answer `503` to a reserve.
- A reset gives the sale a new epoch. Holds and events from before it point to the old one and count for nothing.

### Fail closed
Missing keys, no answer, unsafe settings or the wrong strategy: `503 STOCK_UNAVAILABLE`, retryable, never "sold out". `warm` refuses to fill a sale that
has a reservation, a second ledger row, or a key that is in progress or stored a `201`. The key matters: it is saved before Redis is called, so it reveals
a sale even if Redis lost the stock and the stream together.

### Clock
Deadlines of these holds are set and checked with Redis's `TIME`, inside the scripts. The rule "the database clock decides" becomes "the clock of the
store that decides". Postgres's copy of `expires_at` is used for display and an early `410` at checkout only.

### Durability
AOF on, `noeviction`, a memory limit; the API and the workers refuse to use a Redis without them. `appendfsync` is `always` until Phase 7: `everysec` can
lose about a second, and nothing repairs a lost `SOLD` yet, which would be sold again.

### What it costs (measured 2026-12-24)
2,000 different buyers at once, one API container, `DB_POOL_SIZE` 20, client and all containers on one laptop. Median of 3 runs in rotating order.

| | `atomic` | `redis_lua`, `always` | `redis_lua`, `everysec` |
|---|---|---|---|
| 100 units (1,900 buyers are refused) | **7.68 s** | 9.68 s | 9.54 s |
| 2,000 units (every buyer gets one) | 16.45 s | 12.91 s | **12.85 s** |
| One reserve script, nothing else running | – | 2.39 ms | 0.46 ms |

- `redis_lua` is slower where most buyers are refused and faster where most succeed. It is not "the fastest strategy" in general.
- `always` costs about 2 ms per script for one buyer alone, but almost nothing in the bursts: one sync covers all scripts that arrive together, and the
  API's own Python process is the limit in both cases.
- So `always` costs little here, and there is no measured reason to risk a lost second. Whether that holds with several API containers is for Phase 9.

## Alternatives
- **Hand a hold over to Postgres at checkout.** Payment against expiry becomes a row lock, but Postgres then has to report back to Redis: a second
  direction with its own queue and its own crashes.
- **The webhook moves the counters itself.** Two writers, so the order between buyers is lost.
- **One consumer name per worker with `XAUTOCLAIM`.** The usual pattern. It works in parallel, which breaks the order, and has to guess when a worker is dead.
- **An idempotency key inside the Lua script.** One step instead of two transactions, but the keys would leave Postgres and D2 would be reversed. See
  the measurements.
- **A reservation id computed from the key.** Keys may be used again after 24 h and would return an old reservation.
- **Refilling Redis from Postgres when keys are missing.** Postgres may be behind, and the difference would be sold twice.

## Consequences
- A strategy's changes are not always undone by a rollback (ADR-0001). For `redis_lua`, safe repetition replaces it.
- Postgres shows an earlier moment until the stream is empty. I3, I4 and I5 hold there at once; I1, I2, I6 and I7 after the drain. The new check **R1**
  compares both stores.
- One persister limits the throughput. If it falls behind, selling goes on and Postgres lags further.
- After a crash of the API, a retry with the same key gets `409 REQUEST_IN_PROGRESS` for up to 30 s.
- A unit whose payment was interrupted stays sold until the provider delivers again. If it never does, Phase 7 has to find it.
- **Not covered until Phase 7:** Redis losing data. The sale then stops with `503`, or, if only the last moments are lost, may forget a sale.
- If an interrupted payment is followed by a *different* payment with a wrong amount, both are marked for refund and the unit stays sold. One unit
  too few is sold, never one too many.

Tests: `tests/integration/test_redis_behaviour.py`, `test_redis_stock.py`, `test_redis_lua.py`, `test_redis_reserve.py`, `test_redis_payments.py`, `test_crashes.py`,
`test_journey.py`; `tests/concurrency/test_stream.py`, `test_redis_lua.py`.
