# Phase 6 — Redis + Lua strategy (plan)

Status: **complete: merged into `main` (PR #7), CI green (confirmed 2026-12-25).** The result is at the end; where it differs from
this plan, the result counts.
Source: `docs/plan.md` §7, §8.2–8.5, §8.9, §11 Phase 6; decisions D2, D3, D7, D15, D16, D23. Rules: `CLAUDE.md`. Redis facts were read in
its official docs on 2026-12-24 and are linked where used. Step 61 then tried them on a real Redis 7; all matched.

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

---

# Result (2026-12-24)

## What was built
- **Redis settings** in Compose: AOF with `always`, `noeviction`, a memory limit, a volume. The API and workers refuse to use an unsafe Redis.
- **Four Lua scripts** (`create`, `reserve`, `end_hold`, `trim`) and the `redis_lua` strategy on top of them.
- **`stream_persister`**, a new worker and container: brings reservations, ledger, counters and sale status to Postgres, in order and once.
- **Reserve under a lease** with a saved reservation id; **checkout, payment, late payment, release and the closing of unpaid orders** go by what Redis says.
- **Reports:** check R1 (Redis = Postgres), the number of waiting events, open interrupted payments and resumed payments. `make burst STRATEGY=redis_lua` works.
- One migration, ADR-0002, notes in ADR-0001, 0003 and 0004.

## Your six rules
| Rule | How it is kept | Shown by |
|---|---|---|
| 1 Fail closed | Missing keys → `503 STOCK_UNAVAILABLE`, retryable. `warm` refuses a sale with a reservation, a second ledger row, or a key that may have reserved | `test_redis_lua.py`, `test_redis_reserve.py` |
| 2 Interrupted payment | "Already sold" finishes the order; `2xx` only after the commit; the order stays open meanwhile, also after the hold's deadline and the sale's end; logged and counted | `test_redis_payments.py` |
| 3 Retries | Finished reservations stay until `ends_at` + key retention + 24 h | `test_redis_lua.py`, `test_redis_reserve.py` |
| 4 One persister | Advisory lock in the transaction that writes. The test pauses one, cuts its connection, lets another take over, and wakes it: it cannot commit | `test_stream.py` |
| 5 Stream memory | Trimmed up to the oldest unacknowledged entry, computed inside Redis | `test_redis_stock.py`, `test_stream.py` |
| 6 No Postgres path ends a Redis hold | `sales.stock_epoch` in every such query; a payment under the wrong strategy answers `503` | `test_redis_lua.py`, `test_redis_payments.py` |

## Decisions I made on my own
| Decision | Reason |
|---|---|
| One script `end_hold.lua` instead of `release`, `expire` and `commit` | They differ in one condition. Three copies could drift apart, and "one winner" depends on them agreeing |
| Redis does not store the order id with a sold hold (D49) | A reservation has only one order, enforced by Postgres. "Already sold" therefore already means "to this order" |
| Unpaid orders are closed by how the hold ended, for all strategies (D47) | The deadline proves nothing when Redis may have sold the hold. One rule for all is easier to check. Effect: they are closed one worker tick later |
| A worker with another strategy leaves orders of `redis_lua` sales alone (67a) | It cannot ask Redis. Found while reviewing my own step 67 |
| A sale that is not open stores no key (D48) | A key tells `warm` that units may be gone. Early buyers would otherwise have blocked the sale from starting |
| The buyer's own overdue holds are expired by separate calls, not inside `reserve.lua` | Keeps the script free of loops; each call is safe to repeat |
| `stream_persister` runs with every strategy | A change of strategy leaves no events behind |
| Redis calls: 2 s time limit, one retry | Safe, because every script can be repeated |
| Started Docker Desktop, rebuilt the images, migrated the dev database, gave Redis its volume | Needed for tests and measurements. The comparison used a database of its own, removed afterwards |

## `atomic` against `redis_lua`
2,000 different buyers at once, one API container, `DB_POOL_SIZE` 20, on one laptop (Ryzen 7 7840HS, WSL2) that also ran the client. Three rounds in rotating order, after a
warm-up each time. Every run ended with all invariants holding. Seconds until the last answer:

| | `atomic` | `redis_lua`, `always` | `redis_lua`, `everysec` |
|---|---|---|---|
| **100 units**: 100 buy, 1,900 are refused | 7.54 · 7.76 · 7.68 | 9.68 · 10.38 · 9.45 | 9.68 · 9.54 · 9.29 |
| median | **7.68 s** (260/s) | 9.68 s (207/s) | 9.54 s (210/s) |
| **2,000 units**: everyone buys | 16.26 · 16.87 · 16.45 | 12.91 · 12.86 · 13.51 | 13.11 · 12.70 · 12.85 |
| median | 16.45 s (122/s) | 12.91 s (155/s) | **12.85 s** (156/s) |

**`redis_lua` is slower in the typical flash sale**, where most buyers are refused (26% longer with `always`), and faster when most succeed (22% shorter).

### Where the time goes
CPU seconds used during the burst (medians):

| | API | Postgres | Redis | Persister | Elapsed |
|---|---|---|---|---|---|
| 100 units, `atomic` | 6.69 | 1.62 | 0.15 | 0.19 | 7.68 |
| 100 units, `redis_lua` `always` | 9.09 | 1.99 | 0.30 | 0.35 | 9.68 |
| 2,000 units, `atomic` | 13.48 | 5.06 | 0.25 | 0.34 | 16.45 |
| 2,000 units, `redis_lua` `always` | 12.59 | 3.22 | 0.74 | 1.22 | 12.91 |

- **The limit is our own Python process**, which can use one core. With `redis_lua` it is busy for 94–98% of the time; Redis itself works for less than a second.
- **A refused buyer costs `redis_lua` more work:** read the sale, ask Redis, store the answer in a second transaction. `atomic` does it all in one.
- **A successful buyer costs `atomic` more waiting:** all of them queue for one inventory row, and the API is idle for part of the time. `redis_lua` has no such queue.

One buyer alone, median of 300 reserves, then of 3 rounds:

| | `atomic` | `always` | `everysec` |
|---|---|---|---|
| Whole reserve | 6.86 ms | 10.10 ms | 7.52 ms |
| of it: reserve script in Redis | – | 2.39 ms | 0.46 ms |
| of it: lease transaction | – | 2.30 ms | 2.23 ms |

So `always` costs about 2 ms when Redis has nothing else to do. In the bursts the difference is within the spread of the runs: Redis syncs
[once for all commands that arrive together](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/), before it replies.

**What I conclude, and what I do not.** Keep `always`: here it costs next to nothing. `redis_lua` could gain most from fewer Postgres transactions per reserve (your
decision D44) and from the sold-out check before Postgres (Phase 8). With several API containers the Python limit moves, and the picture may change. That is not measured; Phase 9 does it.

## Killed on purpose
**On the real containers**, `docker kill` during one sale: 2,300 buyers, 2,000 units, about 125 new buyers per second. The persister was set to a slow
pace (one round per second, 100 events), so that events were waiting. A buyer without an answer repeats the request with the same key.

| After | Killed | State at that moment |
|---|---|---|
| 4.1 s | `stream_persister` | 313 buyers had an answer, 259 reservations were in Postgres |
| 12.0 s | `api` | 725 buyers had an answer, but Redis had already given away 743 units |
| 30.9 s | `redis` | 968 answers; restarted from its AOF |
| 42.3 s | – | Every buyer has an answer |

178 requests got no answer, 48 were told to wait for the lease, 28 got `503`. Result: **2,000 units, 2,000 different reservations in the answers, 2,000 rows in Postgres, I1–I7 and R1
hold.** One run. Killing Redis was not required in this phase; it shows that AOF works after a killed process, not after a power cut.

`tests/integration/test_crashes.py` repeats this with real processes on every test run (API and persister, twice each). It moves the 30 s lease forward instead of waiting.

## The journey with an unhappy provider
Same test as in Phase 5, now with the persister as another process. One run with `redis_lua`: 40 captured and 17 failed payments, 10 webhooks doubled, 14 late; 30 orders
paid, 10 to refund, 5 unpaid. All 30 units sold, no payment lost, all invariants and R1 hold.

## Test results
- Lint and types clean; **393 tests pass** (321 before the phase).
- Concurrency suite: **20 of 20 runs passed**, 144 tests each (128 before), as five parallel lanes of four with their own databases.
- Bugs put back on purpose: 36. One had no effect, because the line above it already refuses. Of the other 35, 31 were caught at first and one more only because my version of it
  did not even run. The three real gaps (how long Redis keeps reservations, a hold that ends during the provider call, a reset while the persister writes) got tests in 68a. Now
  all 35 are caught, and two unchanged copies pass.

**One commit broke your rule.** `9de11f1` (step 62) was committed although 1 of 327 tests ended in an error: I read the end of the output and missed the exit code. The cause was the
test setup (a Redis database number that does not exist), not the product. `61a`, the next commit, fixes it. Since then a script commits only when everything passed.

**Not tested:** a power cut, a full disk, several API containers behind nginx, Redis losing its data during a sale (it stops with `503`; the repair is Phase 7), and Razorpay.

## Commits
On branch `phase-6-redis-lua`, merged with PR #7.

| Commit | Message |
|---|---|
| `55cfa9f` | 61 - configure Redis to keep stock safe and pin the behaviour redis_lua relies on |
| `9de11f1` | 62 - add the ledger unique index, the saved reservation id and the stock epoch |
| `731a097` | 61a - keep the Redis database numbers of the test parts in range |
| `63fba4c` | 63 - add the Lua scripts that create, reserve, end holds and trim the stream |
| `10048e2` | 64 - add the redis_lua strategy, refuse to refill a used sale and keep other strategies off its holds |
| `f34e37a` | 65 - reserve under a lease with a saved reservation id, so a retry never takes a second unit |
| `6ee9c77` | 66 - add the stream persister: in order, once, and one at a time |
| `3d26979` | 67 - pay, release and close orders by what Redis decided, and finish interrupted payments |
| `ba3f86e` | 68 - compare Redis with Postgres, reset sales into Redis, and survive killed processes |
| `61a93e9` | 67a - let only a worker that can ask Redis close orders of a redis_lua sale |
| `ec1edc7` | 68a - test three things that deliberate bugs showed to be untested |
| (this one) | 69 - write ADR-0002 and the Phase 6 report |

## Try it
```
make up && make migrate && make seed
make burst STRATEGY=redis_lua
uv run python -m benchmark.invariant
uv run pytest -s tests/integration/test_crashes.py     # prints a CRASHES line
```
After `make seed` alone the demo sale has no stock in Redis and answers `503`; the burst resets it.

## Open
- **Decided 2026-12-25 (D50):** the idempotency lease stays in Postgres; to be revisited with the Phase 9 measurements.
- Phase 7: rebuild Redis after data loss; find payments whose webhook never comes again; then choose `appendfsync` for good.
- If Redis loses a sale's keys between warming and start, the sale answers `503` until an admin reset.
- The manual Razorpay run from Phase 5. It must be done before Phase 9 (D51).

## Pull request
Title: `Phase 6: redis_lua strategy`

```markdown
## What
A sixth inventory strategy: Redis owns the stock and the holds of a sale, and Postgres follows through a stream.

- Reserve, release, expiry and sale are Lua scripts that are safe to repeat; each writes its event in the same step
- `stream_persister` applies the events to Postgres in order and once; one works, others stand by
- The reservation id is saved with the idempotency lease before Redis is called, so a retry never takes a second unit
- A payment that Redis accepted but Postgres did not commit is finished by the provider's next webhook; nothing closes the order meanwhile
- Missing or unsafe Redis: `503`, never "sold out", never a refill
- `sales.stock_epoch` says who owns a sale's stock; the other strategies leave those sales alone

## Behaviour change for the other strategies
An unpaid order becomes `FAILED` once the expiry worker has ended its hold, no longer at the deadline itself.

## Migration
`9eea4ed10ff2`: unique index on `inventory_ledger (reservation_id, event_type)`, `idempotency_keys.reservation_id`, `sales.stock_epoch`.

## Measured (2,000 buyers, one API container, median of 3)
| | atomic | redis_lua, fsync always |
|---|---|---|
| 100 units | 7.68 s | 9.68 s |
| 2,000 units | 16.45 s | 12.91 s |

The API's Python process is the limit, not Redis. Details in `docs/phases/phase-6.md`.

## Tests
393 pass, concurrency suite 20 of 20, API, persister and Redis killed during a sale without losing or overselling a unit.

## Not included
Rebuilding Redis after data loss (Phase 7).
```
