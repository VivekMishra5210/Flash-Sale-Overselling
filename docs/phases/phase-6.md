# Phase 6 — Redis + Lua strategy (plan)

Status: **approved 2026-12-24 with the recommendations on decisions 1–3; being built.**
Source: `docs/plan.md` §7, §8.2–8.5, §8.9, §11 Phase 6; decisions D2, D3, D7, D15, D16, D23. Rules: `CLAUDE.md`. Redis facts were read in
its official docs on 2026-12-24 and are linked where used. **None was tried on a real Redis yet** (Docker was not running); step 61 does that first.

Goal: `redis_lua` sells the stock from Redis, Postgres catches up through a stream, and a crash between the two never sells a unit twice.

## The idea in four rules
Until now one Postgres transaction covered everything. Two stores have no shared transaction, so the design rests on these rules:

1. **Redis decides, always first.** Every change to a hold (reserve, release, expire, sell) is one Lua script. Redis runs one script at a time,
   and nothing else runs meanwhile ([docs](https://redis.io/docs/latest/develop/programmability/)). Postgres never decides about stock.
2. **Every script is safe to repeat.** It looks at the reservation first. If the work is already done, it returns the same answer again.
3. **The change and its event are one step.** The same script changes the stock and `XADD`s the event, so no change can lack its event.
4. **Postgres stock follows the stream, in order, once.** Only `stream_persister` moves the `inventory` counters and the ledger. So the counters
   in Postgres are always an exact *earlier* state of Redis, never a mixture.

## Your eight questions

### 1. Payment and expiry at the same moment: who wins?
**The first script to run in Redis.** Both check the same reservation, with the same clock, in the same single-threaded place:
- `commit.lua`: `HELD` and `expires_at > now` → `SOLD`, remembering the order id.
- `expire.lua`: `HELD` and `expires_at <= now` → `EXPIRED`, units back.

Both conditions can never be true, and neither script touches a hold that is no longer `HELD`. So a payment is not "confirmed in Postgres while
Redis owns the hold": the webhook asks Redis **before** it commits.

Webhook: open the transaction → lock event and order, check amount and currency → `commit.lua` → write payment, order `PAID`, reservation
`CONFIRMED`, outbox → commit. If expiry won, `commit.lua` says no and the late-payment path of ADR-0004 runs: take the units again, or refund.

*Rejected:* handing a hold over to Postgres at checkout. It makes the race an ordinary row lock, but then Postgres must report results back
to Redis: a second sync direction with its own queue and its own crashes.

### 2. A crash between the two stores
Because Redis always goes first, "Postgres committed, Redis not told" cannot happen through a crash of the API or a worker. The reverse can:

| The process dies after Redis, before Postgres, during | State | Repaired by |
|---|---|---|
| Reserve | Unit held, answer not saved | The retry (question 3). No retry: the hold expires like any other |
| Release, expiry | Units already back in Redis | `stream_persister`, normally within a second |
| Payment | Redis `SOLD`, order still unpaid | The provider: it got no `2xx`, so it sends the webhook again. The event id was rolled back, so it counts as new; `commit.lua` sees the same order id and says yes again, even after `expires_at` |
| Late payment | New reservation sold, order unpaid | The same. The new reservation's id is derived from the order id, and reserving + selling is one script, so a repeat finds the same one |

While a payment waits for redelivery the unit cannot be sold to anyone else: the failure is "one unit too few on sale for a while", never an
oversell. Phase 5 already relies on redelivery for every failed webhook. If the provider gives up (Razorpay: after 24 h), the unit stays
`SOLD` without a paid order; I2 shows it, and Phase 7 repairs it.

One change this needs: a late payment must first ask Redis whether its order already has units, and only then whether the sale is over.
Otherwise a redelivery after `ends_at` would refund a buyer whose unit is sold.

**What this does not cover: Redis itself losing data.** If Redis forgets a `SOLD`, the hold comes back, expires, and the unit is sold twice.
Nothing before the Phase 7 rebuild repairs that, hence decision 1.

### 3. Retry after a crash: the same reservation
The reservation id is chosen **before** Redis is called and saved with the idempotency lease, in a new column `idempotency_keys.reservation_id`.
1. Transaction: `INSERT` the key as `IN_PROGRESS` with a new UUID4 and the 30 s lease. Commit.
2. `reserve.lua` with that id. No transaction is open.
3. Transaction: if the lease is still ours, store the answer.

After a crash in step 2 or 3, the retry takes over the lease, **reads the same id**, and calls `reserve.lua`, which finds `res:{id}` and returns
it unchanged. Until the lease runs out (at most 30 s) the retry gets `409 REQUEST_IN_PROGRESS`.

**A trap in today's code:** on an error, `abandon_lease` *deletes* the key. If Redis times out, the script may still have run; deleting the row
loses the id, and the retry takes a second unit. So this path ends the lease at once but keeps the row and its id.

*Rejected:* an id computed from the key: keys are deleted after 24 h and may then be used again, which would return the old reservation.

### 4. Can a release or expiry reach Postgres before its reservation?
**In the stream, no:** the scripts write in the order in which things happened, and one persister at a time reads in that order (question 5).

**Around the stream, yes:** checkout needs the row at once, so it copies the reservation from Redis into Postgres, perhaps before the persister has
seen it. This makes it harmless:
- Every event carries the whole reservation, so any of them can create the row.
- A row's status only moves forward: from `HELD` to one end state. A late `RESERVED` never turns `EXPIRED` back into `HELD`.
- Checkout and webhooks write only the row. **Counters and ledger belong to the persister**, and a new unique index on
  `inventory_ledger (reservation_id, event_type)` lets each event count once: the counters move only if the ledger row was really inserted.

The order across *different* buyers matters too. If B's reservation of the last unit arrived before A's release of it, Postgres would compute
`available = -1` and its `CHECK` would refuse. That is why there is one active persister, not several in parallel.

### 5. A dead worker's unacknowledged messages
**The next persister, straight away.**
- All instances use the same consumer name. Reading with id `0` returns what was delivered to that name but not acknowledged
  ([XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/)); each round reads these first, then new ones (`>`).
- A round is: begin → `pg_try_advisory_xact_lock` → read → apply → commit → `XACK`. Without the lock an instance does nothing, so extra ones are
  only standby. When a process dies, its connection closes and Postgres frees the lock.
- Death after the commit but before `XACK`: the batch is read again, and the ledger index makes it a no-op.

*Rejected:* one consumer name each plus `XAUTOCLAIM`, the usual pattern. It waits for an idle time that must be guessed, and it processes in parallel, which
breaks the order above. **Price:** one persister is the throughput limit. It writes in batches; the burst will show whether it keeps up.

An event that cannot be applied stops the persister, loudly and with retries. Skipping it would make every later number wrong. Selling continues.

### 6. Which clock?
**Redis's own clock, read once with `TIME` inside each script.** `reserve.lua` also computes the deadline with it:
`min(now + hold_ttl, ends_at)`. One clock both sets and checks a deadline, so a difference between the two servers cannot create two winners.

Our rule exists so that containers with different clocks cannot disagree. It becomes: **the store that decides uses its own clock; never a
container clock.** For `redis_lua` that is Redis, for the other strategies Postgres.

Postgres still compares its copy of `expires_at` with `now()` in three places. None decides about stock:
- Checkout may refuse a few milliseconds early or late. A payment is decided in Redis anyway.
- `fail_unpaid_orders` may mark an order `FAILED` slightly early. A capture still turns it into `PAID`, as today.
- Statistics and invariant reports.

Whether the sale has started stays a Postgres check. Warming compares the two clocks and logs a warning above 1 s.

### 7. Redis settings
| Setting | Value | Why |
|---|---|---|
| `appendonly` + a Docker volume | `yes` | Today Redis has neither: removing the container loses everything |
| `appendfsync` | `always` for now (decision 1) | Synced before the reply is sent; `everysec` may lose a second ([persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)) |
| `maxmemory-policy` | `noeviction` | No key is ever evicted; a full Redis refuses writes instead ([eviction](https://redis.io/docs/latest/develop/reference/eviction/)) |
| `maxmemory` | 512 MB, configurable | The default is no limit; then the system may kill Redis |

- **Full Redis:** `reserve.lua` is refused → `503`. Sell, release and expire carry the
  [`allow-oom`](https://redis.io/docs/latest/develop/programmability/lua-api/#script_flags) flag, so paying still works.
- **Stream size:** trimmed only up to what the persister has acknowledged. Never `MAXLEN`: it can drop unread events.
- **Clean-up:** a sale's keys get a time limit of 48 h after `ends_at`, longer than the provider's 24 h of redelivery.
- **Check at start:** with `redis_lua`, the API and workers refuse to start on an evicting policy or without AOF (tests and CI are exempt from the AOF part).
- **Missing keys fail closed:** a live sale without its Redis keys answers `503`. It never says "sold out" and never reloads from Postgres, which may be behind.

### 8. What holds immediately, and what after the drain?
"Drained" = nothing unread and nothing unacknowledged in the stream.

| | In Redis | In the Postgres report |
|---|---|---|
| I1 No oversell | Immediately | After the drain: rows copied early by checkout may run ahead of the counters |
| I2 Conservation | Immediately | The counters always add up; counters = reservation rows after the drain |
| I3 Non-negative | Immediately | Immediately |
| I4 One-to-one | – | **Immediately**: `CONFIRMED`, `PAID` and the payment are one transaction, and only the webhook writes `CONFIRMED` |
| I5 Ledger = counters | – | **Immediately**: same transaction |
| I6 Customer limit | Immediately | After the drain |
| I7 Idempotency | Buyers see it immediately | After the drain: the stored answer may name a row that is not there yet |

Exception: a payment interrupted as in question 2 keeps I2 failing until its redelivery. New check after the drain: **Postgres counters = Redis counters.**
The admin report shows the number of waiting events; tests and the burst wait for zero, with a time limit. All of this assumes Redis lost nothing.

## The owner's six rules, checked against this plan (2026-12-24)
| Rule | Gap found | Fix |
|---|---|---|
| 1 Fail closed | "`warm` only creates" is not enough: if Redis loses a live sale's keys, warming again would create them with full stock | `warm` also asks Postgres. It refuses if the sale has a reservation, a ledger row besides the opening entry, **or an idempotency key that may have reserved**. The last one matters because the key is saved before Redis is called, so it shows even a reserve the stream never delivered |
| 2 Interrupted payment | `fail_unpaid_orders` closes an order when its hold is over by the Postgres clock. With Redis `SOLD` and Postgres still `HELD`, that closes a paid order | An order is closed only if its reservation is `EXPIRED` or `RELEASED`, and Redis, asked while the order row is locked, has not sold units to it. Resumed payments are logged and counted; the report shows how many are open |
| 3 Retries | Key retention is configurable, the 48 h were not | Redis keeps finished reservations until `ends_at` + key retention + 24 h |
| 4 One persister | None: the lock is in the same transaction as the writes, so a paused persister that lost its connection cannot commit | – |
| 5 Stream memory | "Up to what I acknowledged" relied on the process's own memory | The limit is computed in Redis from the group's oldest unacknowledged entry |
| 6 No Postgres path ends a Redis hold | A worker started with another strategy would expire the copied rows | New column `sales.stock_epoch`: set while Redis owns the stock. The Postgres strategies skip such sales, and reserve answers `503` if the running strategy does not own the sale |

`stock_epoch` is also part of every Redis key name and event. A reset gives the sale a new epoch, so events and holds from before it can never touch the new stock.

## Traps
| Trap | Consequence | Design |
|---|---|---|
| The service trusts `sales.status`, which lags | "Sold out" stored as a final answer although units are back | For `redis_lua`, Postgres only says whether the sale is open. "Sold out" comes from Redis |
| A buyer's own overdue hold still counts | A final `CUSTOMER_LIMIT_REACHED` that is wrong (D23) | Before refusing, `reserve.lua` expires that buyer's overdue holds |
| Warming runs twice | A live sale gets its full stock back | `warm.lua` only creates; it never overwrites |
| Checkout or release right after reserve | `404`: the row is not in Postgres yet | A new strategy step, `persist_hold`, copies it first; it does nothing for the other strategies |
| A script fails half-way | The docs promise no rollback | Check everything first, write last |
| Admin reset while old events wait | They change the fresh counters | Reset takes the persister's lock and gives the sale a new epoch; events of the old one are ignored |

## Decisions for you
1. **`appendfsync always` until Phase 7, then choose with measured numbers.** `docs/plan.md` §8.9 prefers `everysec`. I recommend `always` because nothing
   can yet repair a lost second, and a lost `SOLD` is an oversell. It is slower; one setting (`REDIS_APPENDFSYNC`) changes it.
2. **A payment no longer moves the Postgres counters itself.** §8.2 puts counters and ledger into the webhook's transaction. For `redis_lua` only, they
   follow through the stream. Otherwise two writers would break the order in question 4.
3. **Keep the idempotency lease in Postgres (D2), and measure.** Each reserve then costs two small Postgres commits, so `redis_lua` **may not beat `atomic`** on
   this machine. The alternative is to keep the key inside `reserve.lua`: one step, no 30 s wait, probably much faster, but it reverses D2 and moves the
   keys out of Postgres. I recommend D2 now, and deciding with the burst result.
4. **Commits:** do you want to repeat the permission (one commit per step, `61 - …` to `69 - …`, never push)? Without it, you commit.

## Steps
| Step | Content |
|---|---|
| 61 | Redis settings, volume, start check. Tests that pin the Redis behaviour this plan relies on: script errors, `allow-oom`, re-reading with id `0`, restart with AOF |
| 62 | Migration: ledger unique index, `idempotency_keys.reservation_id`, `sales.stock_epoch` |
| 63 | `warm`, `reserve`, `release`, `expire`, `commit` scripts, tested directly against Redis |
| 64 | `redis_lua` strategy, `persist_hold`, factory; expiry through the existing worker |
| 65 | Reserve under the lease: same id after a crash, `503` when Redis is down |
| 66 | `stream_persister`: ordered, one active, repeat-safe, trimming, sale status |
| 67 | Checkout, payment and late payment through Redis |
| 68 | Reports, reset, burst; concurrency suite and the unhappy journey for `redis_lua`; crash tests |
| 69 | ADR-0002, docs, report with the burst result |

**Files:** new `app/lua/*.lua`, `app/strategies/redis_lua.py`, `app/services/stream.py`, `workers/stream_persister.py`, one migration, ADR-0002. Changed: strategy
interface and factory, services `reservations`, `checkout`, `idempotency`, `payments/webhooks`, `sales`, `invariants`; `workers/common.py`, `docker-compose.yml`,
config, burst. No new dependency.

**ADR-0001 needs a note:** it says a strategy's changes roll back with the caller's transaction. Redis changes do not; rule 2 replaces that.

## Tests that prove it
- **Races, order forced both ways:** payment and expiry, payment and release, two buyers and one unit.
- **Crashes, by stopping at the exact point:** after `reserve.lua`; after `commit.lua`; persister before its commit, and between commit and `XACK`.
- **Order:** checkout before the persister; a repeated batch; two persisters at once.
- **Existing suites:** `redis_lua` joins the concurrency suite and the Phase 5 journey, with the expiry worker and persister as real processes.

## Done when
- `redis_lua` passes the concurrency suite 20 of 20 times, and all invariants hold after the drain.
- Every crash in question 2 has a test that ends with the right stock and no lost payment.
- The five other strategies still pass everything.

## Not in this phase
Rebuilding Redis after data loss, the reconciler and killing Redis mid-sale (7) · waiting room and the sold-out check before Postgres (8) · metrics and the full benchmark (9).

Known gap until Phase 7: if a payment is interrupted after `commit.lua` and, before its redelivery, a *different* payment with a wrong amount arrives for the
same order, both are refunded and the unit stays `SOLD`. No oversell and no lost money, but one unit is not sold.

## What you should be able to explain
1. Why Redis goes first in every flow, and what would break the other way round.
2. Why the reservation id is saved before Redis is called, and why the lease row must survive a timeout.
3. Why one persister, and what a second one in parallel would do to `available`.
4. Why I4 and I5 hold at once in Postgres while I2 has to wait.
5. What `appendfsync everysec` can cost here, in units and not in seconds.
