# Phase 7 — Outbox relay, reconciliation, chaos (plan)

Status: **complete, merged into `main` (PR #8), CI green (confirmed 2026-12-25).** All seven decisions were approved. Branch `phase-7-reconcile-chaos`.
**The result is at the end.**
Source: `docs/plan.md` §8.8, §8.9, §11 Phase 7, §12.3; ADR-0002, 0004, 0005; decisions D42, D50. Rules: `CLAUDE.md`. External facts were read in the
official docs on 2026-12-25 and are linked where used.

Goal: whatever dies during a sale, the stores agree again afterwards, no unit is sold twice, and no captured money is forgotten.

## The owner's eight rules, checked against this plan (2026-12-25)
| Rule | Gap found | Fix |
|---|---|---|
| 1 Epoch check at commit | Checkout was missing from the list | Saving a `201`, a checkout and a payment each check `stock_epoch` (and that the sale is not paused) in the transaction that saves |
| 2 Atomic read, position per epoch | The plan stored one position for the whole stream | Table `stream_positions`, one row per epoch. The Redis side was already one script |
| 3 Pause, check again, one reconciler | The plan had no paused state: it changed the epoch at once and never looked again. Nothing stopped two reconcilers | New column `sales.stock_paused_at`. Pause → wait for requests under way → check again → repair or resume. One advisory lock per sale. Every write of the repair requires that the pause is still its own |
| 4 `naive`, `local_lock` | None | – |
| 5 Lost webhooks | "A report for a person" was vague | `orders.review_reason`, set after 48 h with the reason |
| 6 The two gaps | Tests were planned, not "failing test first" | Each test is run against the old code first; its failure is in the result below |
| 7 Provider keys | **Already broken in merged code:** log lines of an exception contained the local variables of every frame, and with them both Razorpay secrets | Local variables are no longer logged; a test checks it |
| 8 `chaos.py` | "Ports of its own" was not specific | Ports 18000 and up; it refuses a port that is in use |

Where the text below differs from this table, the table counts.

## The idea in four rules
1. **Postgres holds a proof of every reservation we confirmed to a buyer.** The `201` is sent only after the answer is committed on the idempotency key, with
   reservation id, customer, quantity and deadline. So Redis can be rebuilt without Redis. This works *because* the lease stays in Postgres (D50); Phase 9
   must weigh that too.
2. **Lag is calculated, not guessed.** Postgres records up to which stream entry it has applied. Everything after that is lag, to the unit. The rest is drift.
3. **There is one repair for Redis: a new epoch.** We never correct Redis counters while buyers are active. The sale pauses (`503`), is rebuilt under a new
   `stock_epoch`, and continues. The old stock can no longer count, whatever still happens to it.
4. **When the evidence conflicts, sell too little.** A repair may leave a unit unsold. It may never free one that could be sold.

## Your ten questions

### 1. Redis loses everything mid-sale
**Noticed by:** the sale's keys are missing. From that moment every reserve answers `503`, as today. The reconciler finds it within one round (every 5 s).

| | After the rebuild |
|---|---|
| Hold with a `201`, already in Postgres | Rebuilt: same id, same deadline |
| Hold with a `201`, only in the lost stream | **Rebuilt too**, from the stored answer on its idempotency key |
| Paid order | Rebuilt as sold, from the `CONFIRMED` reservation |
| Hold whose deadline has passed | `EXPIRED`, units back |
| Release that was answered but only in the stream | Today it would be lost, and the hold would block its units until its deadline. Fix: a release also writes its row in Postgres before it answers |
| Payment that Redis accepted but Postgres did not commit | "Sold" is lost. The rebuild asks the provider about the sale's open orders and counts captured ones as sold (question 6) |

**Lost for good:** reservations that never got an answer, and the exact times of lost releases and expiries. Nobody was promised the former.

**What a buyer sees:**
- During the pause: `503 STOCK_UNAVAILABLE`, for reserve, checkout and release. The provider's webhook gets it too. All may be repeated.
- With a `201`: afterwards everything works as before. If the deadline passed meanwhile: `410 HOLD_EXPIRED`. Deadlines are not extended.
- Without an answer: the retry with the same key makes a normal new attempt: `201`, or `409 SOLD_OUT` if others were faster.
- Paid, but the provider did not answer during the rebuild either: the hold is rebuilt as unpaid. If the webhook comes after its deadline, the late-payment rule
  applies (ADR-0004): new units if there are any, otherwise a refund.

**Two gaps I found by reading today's code.** Both come from taking "Redis does not know this hold" for "the hold has ended":
- A payment whose webhook arrives after `ends_at`, for a hold Redis lost, is marked for refund although the buyer paid in time.
- Checkout of a hold that is only in the lost stream answers `404`. It must be `503`.

### 2. Lag or drift, and repairing without a race
**Telling them apart.** Each round, per sale:
1. Take the persister's lock for the length of the check, so Postgres stands still. Selling does not need that lock.
2. One Lua script reads the Redis counters and the stream's last id `S`, in one step.
3. Read the Postgres counters and the last applied id `P`, which the persister will save in the transaction that applies the events.
4. Add the sale's events between `P` and `S` to the Postgres counters.

The result must equal the Redis counters **exactly**, at any moment and under any load. No waiting time or tolerance has to be chosen. If `P` is
beyond `S`, Redis has lost data.

**What totals cannot show:** Redis restarts with an older state that agrees with an equally old Postgres. So there is a second check per reservation: every live
promise in Postgres must exist in Redis. Postgres is read first; a promise is always in Redis before it is in Postgres, so lag cannot cause a false alarm.
It runs once a minute, and at once when Redis's [`run_id`](https://redis.io/docs/latest/commands/info/) has changed, which means a restart.

**The repair:**

| Step | What | Why it is safe |
|---|---|---|
| 1 Pause | Set `stock_paused_at`, commit; then lock the sale `FOR UPDATE` once, to wait for requests under way | From here on everything answers `503` |
| | Check again. No drift any more: resume | A wrong alarm costs a short pause and changes nothing |
| 2 Collect | Ask Redis, if it answers, and the provider what was sold | Read only |
| 3 Postgres | Write a new `stock_epoch`, add missing reservations and ledger rows, set the counters, commit | Question 4 |
| 4 Redis | Delete the old stock, write the reservations in batches; **last**, one script creates the counters | Until that script has run, the sale has no stock |
| 5 Resume | Check once more, then clear `stock_paused_at` | Only if the pause is still ours |

**Requests that are under way** are the real danger: one that got its unit from the old stock and stores its `201` after we have counted. So reserve, release and
payment take `FOR KEY SHARE` on the sale and compare the epoch before they commit; a payment does so before it asks Redis. That lock conflicts only with `FOR UPDATE`
([docs](https://www.postgresql.org/docs/16/explicit-locking.html)): buyers do not block each other or the persister, but the fence waits for those already
there, and whoever comes later sees the new epoch and gets `503`. The Lua scripts also refuse a hold of another epoch.

A crash between the steps leaves the sale paused. The next round finds that, checks, and finishes or starts again.

**The price:** the sale pauses for the rebuild. The length grows with the number of reservations; I will measure it.

*Rejected:* correcting single Redis counters while the sale runs. Shorter, but every kind of drift needs its own script, and each could race a buyer.

### 3. Which store wins

| Drift | Wins | Action |
|---|---|---|
| Postgres behind by unapplied events | – | None: lag |
| Redis has no keys, or lacks a promise | Postgres | Rebuild |
| Counters differ after adding the lag | The reservations, one by one | Rebuild |
| Any store says a hold is **sold**, another says held or nothing | **Sold** | Stays sold; the order is finished as in question 6 |
| Redis says sold, Postgres has it `EXPIRED` or `RELEASED` | Postgres: its units may be sold again already | The payment follows the late-payment rule |
| `inventory` differs from the reservations (Postgres strategies) | The reservations: they are what buyers were promised | Correct the counters, question 4 |
| `sales.status` differs from the stock | The stock | `LIVE` ↔ `SOLD_OUT`, never out of `ENDED` |
| More promised than exists | Nobody | Report only, question 5 |

**Sold units stay sold** because `available` is never corrected directly. It is always calculated: `total − held − sold`, where sold is the union of `CONFIRMED`
reservations, `SOLD` ledger rows, Redis and the provider's captures (except the row above where the hold had already ended). If the result is negative for
`redis_lua`, the sale stays closed and the report says so. An unpaid hold then runs out and makes room, or a person decides.

### 4. Ledger append-only, I5 true
The reconciler only ever **inserts** ledger rows, in the same transaction as the counter change:
1. **What really happened gets its real row.** A hold found only on its idempotency key gets the missing `RESERVED`, an overdue one also `EXPIRED`. This uses the
   persister's own code: the unique index on (reservation, event) stops a second row, and the counters move only by rows really inserted.
2. **What cannot be explained gets one `ADJUSTED` row** with the difference. Example: the ledger adds up to 40 available, the reservations prove 38 → a row with −2,
   and `inventory` is set to 38. No old row is changed; the correction itself is visible.

For Postgres strategies the `inventory` row is locked first and the reservations are read after that. Every writer changes `inventory` in its transaction,
so no half-finished change can be counted.

Each finding is saved in a new table `drift_reports`: sale, kind, all numbers before and after, action, time. It is only added to, and an admin reset keeps it.

### 5. `naive` really oversells
**The reconciler reports and touches nothing.** Two independent reasons not to repair:
- The running strategy is `naive` or `local_lock`. A repair during the sale could even *prevent* some of the oversell we want to show.
- More units are promised than exist, under any strategy. No number in `inventory` can make that right.

It writes one `OVERSOLD` report with the number of units and logs an error; repeated only when the numbers change. Counters, ledger and reservations stay
as they are, so every check that failed before fails afterwards too. Who loses their unit is a business decision, not a repair.

### 6. Redis says sold, the webhook never comes back
**The reconciler asks the provider**, with [`GET /v1/orders/{id}/payments`](https://razorpay.com/docs/api/orders/fetch-payments/).
- **When:** first 60 s after the sale appears in the ledger without a paid order. Then with growing pauses, up to 48 h. Webhooks are normally faster.
- **Captured:** it goes through the *same* function as a webhook, with the same row lock and the same check of payment id and amount. If webhook and answer come
  together, one waits and then finds the work done.
- **Not captured, or no answer:** the units stay sold and it asks again. After 48 h: a report for a person. Never back on sale, because Redis sold only
  after a correctly signed `captured`.

**The same loop covers a wider hole:** the webhook never arrived at all, so Redis knows nothing either and the order ends as `FAILED` although money was taken. This
can happen with every strategy. So orders whose hold ended unpaid are asked about as well; ADR-0004 left that to this phase.

**Consequence for D40:** the reconciler needs the provider's API key. It does not get the webhook secret.

### 7. The relay publishes twice
It will happen, and it cannot be excluded: Redis and Postgres share no transaction. The alternative, marking first and publishing after, loses events. So the promise is
**at least once**, and consumers must cope:
- Each event carries `event_id` = `outbox.id`, the same in every copy.
- A consumer saves that id in the transaction of its own effect and skips known ones, as we do with `processed_webhooks`.
- **Order is not promised either.** Ids are given at insert, not at commit, and several relays may run. Our two events are final facts, so no consumer needs an order.

There is no consumer yet, so the test brings a small one: kill the relay between publishing and marking, see two copies and one effect.

*Rejected:* using `outbox.id` as the stream id, so that Redis refuses the copy. It also refuses an event that committed late with a smaller id, and that one would be lost.

### 8. A stream without a consumer, and `noeviction`
**`XADD` with `MAXLEN ~ 10000`.** This drops old entries [even if nobody has read them](https://redis.io/docs/latest/commands/xadd/). Here that is right; for the stock stream it is forbidden:

| Stream | Original | Trimming |
|---|---|---|
| `fg:events` (stock) | The stream itself | Only what Postgres has applied. Never `MAXLEN` |
| `fg:outbox` (new; `events` in the plan) | The `outbox` table | By length. A slow consumer can be given old events again from the table |

So the outbox stream has a bounded length; I will measure its size in bytes and record it next to the 512 MB limit. Also: the relay stops above 80% memory, so
it does not take the last space from reservations. Its rows then wait in Postgres. What can still fill Redis is `fg:events` when the persister is dead for long;
the reconciler logs its length and age as an error.

### 9. C3: kill one of several API replicas
**Run it now, with two API containers and without nginx.** Reasons:
- "Done when" asks for every scenario. Moving C3 would leave the phase unfinished.
- What it should prove needs no load balancer: a buyer's retry reaches a *different* process, waits for the dead one's lease, and gets the same reservation. Phase 6 only
  restarted the same API.

The second container exists only in the chaos stack; the script switches to the other port when one fails. What stays for Phase 8: whether nginx itself notices the dead
replica. C3 is then repeated behind it.

### 10. `chaos.py` touches only its own containers
It never works on your dev stack. It starts its **own Compose project**, `flashguard-chaos`, with its own containers, network, volumes and ports.
- **Finding:** only by the labels Compose sets: `com.docker.compose.project` = `flashguard-chaos` **and** `…project.working_dir` = this repository. Then it
  acts on that container id. Never by name or pattern, and never `prune`.
- **Refusing:** if a project of that name exists from another directory, if Docker is not the local socket, or if a service does not have exactly the expected containers.
- **Cleaning up:** `down -v` for this project only. Your `pgdata` and `redisdata` belong to the project `flashguard`, which that command does not touch.

This needs configurable host ports in `docker-compose.yml`; the defaults stay the same.

## Chaos scenarios
All with `redis_lua`; C3 to C7 also with `atomic`. Each ends with: wait until settled, reconcile, all invariants, drift found and repaired, length of the pause.

| ID | Fault | Expected |
|---|---|---|
| C1 | Kill Redis, restart after 5 s | AOF brings everything back; no drift |
| **C1b** (new) | Kill Redis **and delete its data** | Rebuild; every `201` still valid |
| C2 | Kill `stream_persister`, restart after 10 s | Large lag, **no** drift reported |
| C3 | Kill one of two API containers | Question 9 |
| C4 | Provider: 30% failures, 20% duplicates, webhooks after the hold's end | All captured money on a `PAID` order or marked for refund |
| C5 | Kill `expiry_worker` while holds expire | Units come back later; no drift |
| **C6** (new) | The provider never delivers some webhooks | Question 6 finishes the orders |
| **C7** (new) | Kill `outbox_relay` while it publishes | Copies possible, no event missing |

## Decisions for you
1. **Keep `appendfsync always` for good** (closes D42). In Phase 6 it cost almost nothing in the bursts. With `everysec`, Redis can come back a second older and sell a
   unit twice *before* the reconciler notices; no repair undoes that. `everysec` stays available as a setting.
2. **Rule change in `CLAUDE.md`:** "never a refill" becomes "only the reconciler rebuilds stock, in a new epoch, after subtracting every promise".
   `docs/plan.md` §8.9 says "Postgres is the source of truth"; it becomes the table in question 3.
3. **The reconciler repairs by itself**, except in the cases of question 5. The alternative is to report only and repair through `POST /admin/reconcile`. I recommend
   automatic: a lost Redis would otherwise stop the sale until somebody wakes up.
4. **The reconciler gets the Razorpay API key** (changes D40), and your manual run gets one more step: check the payments call against the real test mode.
5. **Three more scenarios** (C1b, C6, C7). They are the ones that test this phase's own code.
6. **The drift metric:** `docs/plan.md` wants `inventory_drift_total` now, but metrics arrive in Phase 9. I recommend counting in `drift_reports`, the log and the
   admin answer now, and exporting to Prometheus in Phase 9.
7. **Commits:** the same permission as before (one commit per step, `71 - …` to `79 - …`, fixes `71a - …`, never push)? Without it, you commit.

## Steps

| Step | Content |
|---|---|
| 71 | Migration: stream position and `run_id`, `drift_reports`, time of the last provider question on `orders`, index on `idempotency_keys.reservation_id` |
| 72 | The fence: epoch check in reserve, release, payment and the Lua scripts; "Redis does not know it" becomes `503`; a release writes its row |
| 73 | Detection only: exact comparison, check per reservation, `naive` report |
| 74 | Rebuild of a `redis_lua` sale from Postgres and what Redis still has |
| 75 | Repair for the Postgres strategies, sale status, `ADJUSTED` rows |
| 76 | Asking the provider, also during a rebuild; the mock gets the same call and a setting that loses webhooks |
| 77 | Workers `reconciler` and `outbox_relay`, `POST /admin/reconcile`, Compose |
| 78 | `benchmark/chaos.py`, its own Compose project, `make chaos` |
| 79 | Run all scenarios; ADR-0006 (reconciliation and outbox), changes to ADR-0002 and 0004, report, docs |

**Files:** new `app/services/reconcile.py`, `app/lua/` (snapshot, rebuild), `workers/reconciler.py`, `workers/outbox_relay.py`, `benchmark/chaos.py`, one migration, ADR-0006. Changed:
`reserve.lua`, `end_hold.lua`, `redis_stock.py`, `redis_lua.py`, services `stream`, `reservations`, `checkout`, `idempotency`, `outbox`, `orders`, `payments/*`; admin routes, `mock_payment`,
config, `docker-compose.yml`, `Makefile`. **No new dependency.**

## Tests that prove it
- **Fence, order forced both ways:** a reserve, a release and a payment each stopped between Redis and their commit while the rebuild runs.
- **No false alarm:** repeated checks during a burst with a slow persister must find no drift.
- **Real drift found:** wrong counter, missing hold, sold hold turned back into held, older Redis state after a restart, all keys gone.
- **Crash after each repair step:** the next round finishes, and nothing is counted twice.
- **`naive`:** the same rows before and after the reconciler, and I1 still fails.
- **Provider:** answer and webhook at the same time; wrong amount; no answer; Razorpay's documented format with a replaced transport.
- **`chaos.py`:** refuses containers with other labels. Tested with fake answers from Docker, not on your containers.
- As before, I put bugs back on purpose and check that a test catches each one.

## Risks

| Risk | Answer |
|---|---|
| A wrong alarm pauses a healthy sale | The comparison is exact, and step 73 is tested under load before anything may repair |
| The new check makes every reserve slower | One more read by primary key in a transaction that exists already. I measure before and after with `make burst` |
| The rebuild asks the provider about many orders | At most 10 at once and a total time limit; what is still open then is rebuilt as unpaid (question 1) |
| The two stacks together are too much for the laptop | The chaos results are about correctness, not speed. If it matters, stop the dev stack first |

## Done when
- C1 to C7 end with all invariants passing after reconciliation, and the results are recorded.
- After C1b every reservation with a `201` still exists or has ended by its own deadline, and no unit was sold twice.
- No false drift during bursts; the concurrency suite passes 20 of 20.

## Not in this phase
nginx, waiting room, rate limits (8) · Prometheus (9) · losing Postgres · refunds themselves (D4) · a real consumer or merchant webhooks (stretch) · cleaning up the
`outbox` and `processed_webhooks` tables.

## What you should be able to explain
1. Why Redis can be rebuilt although the stream is gone, and what that has to do with the idempotency key.
2. Why the lag can be calculated exactly, and why "wait five seconds and compare again" would be worse.
3. What the fence stops, with the example of a `201` that is stored a moment too late.
4. Why repairs add ledger rows and never change one.
5. Why "exactly once" is not possible for the outbox, and what replaces it.

---

# Result (2026-12-25)

## What was built
- **`workers/reconciler.py`** (every 5 s): finds drift exactly, rebuilds a Redis sale, corrects Postgres counters, asks the provider about unpaid orders.
- **`workers/outbox_relay.py`**: publishes the outbox at least once.
- **The fence**: every save of a reserve, checkout, release or payment checks epoch and pause.
- **`POST /admin/reconcile`** (`?sale_id=` for one sale): the same check, now, with the outcome per sale.
- **`make chaos`**: eight faults on a stack of its own.
- Tables `stream_positions` and `drift_reports`; new columns on `sales` and `orders`. **One migration: run `make migrate`.**

## The owner's eight rules
| Rule | Proof |
|---|---|
| 1 Epoch at commit | `test_epoch_fence.py`: a reserve has its unit, Redis is wiped and rebuilt, the old request saves its `201` → refused with `503`. The same for checkout, payment, release |
| 2 One atomic read, position per epoch | `test_drift.py`: checks during a busy sale with a slow persister, always exactly even |
| 3 Pause, look again, one reconciler | `test_rebuild.py`: false alarm, two reconcilers, a crash after each step, a replaced reconciler |
| 4 `naive`, `local_lock` | `test_reconcile_postgres.py`: every row the same before and after |
| 5 Lost webhooks | `test_polling.py`; chaos C6 |
| 6 The two gaps | Below |
| 7 Keys | `test_secrets_in_logs.py`. **Merged code did leak them** into error logs; fixed in step 71. If you ever ran it with real keys and an error was logged, make new test keys |
| 8 `chaos.py` | `test_chaos_stack.py`: other project, other directory, remote Docker, ports in use |

**The two gaps, first failing on the old code:**
```
payment for a hold Redis lost, after the sale:   assert 204 == 503
checkout of a hold only in the lost stream:      assert (404, 'RESERVATION_NOT_FOUND') == (503, 'STOCK_UNAVAILABLE')
```

## Bugs found while building
- **A rebuild that died at one certain point left the sale closed for ever.** The process stopped after the commit, before it had deleted the old stock. My crash test found it. Now every older
  stock of the sale is deleted (D57).
- **Local variables in error logs** contained both Razorpay secrets (rule 7).
- Four tests depended on timing or on what other tests left behind. Two failed only under load, one only in a certain order. All four are fixed in the tests; the product was right.

## Decisions I made on my own
In `CLAUDE.md` as D56 to D60, reasons in ADR-0006. The ones to look at:
- **A paid hold that ran out during the outage** counts as sold only if units are left. Otherwise its payment is a late one, which can mean a refund.
- **The pause between questions to the provider grows to 6 h at most.** So the mark for manual review comes between 48 h and about 54 h, not exactly at 48.
- **Marked orders are not closed.** If the webhook arrives after all, they are paid normally.
- **Nobody sees the mark yet** except in the log and the table. An admin list or an alert would be Phase 9.

## Chaos: every scenario 3 times, 39 runs, 0 failed
60 units, 150 buyers within 6 s. Raw data: `benchmark/results/chaos-20261225T125428Z.json`. Times are the three runs, in seconds.

| ID | Strategy | Longest gap without a sale | Until everything agreed | Drift found → repaired |
|---|---|---|---|---|
| C1 Redis killed | `redis_lua` | 7.33 · 7.37 · 7.17 | 0.73 · 1.04 · 1.68 | None |
| C1b Redis and its data | `redis_lua` | 6.67 · 7.20 · 3.53 | 2.05 · 1.16 · 2.03 | **`STOCK_MISSING` → `REPAIRED`** for both sales, all 3 runs |
| C2 `stream_persister` | `redis_lua` | 0.13 · 0.16 · 0.21 | 2.90 · 2.04 · 2.91 | None; 217 · 216 · 219 events of lag |
| C3 one of two APIs | `redis_lua` | 0.21 · 0.27 · 0.17 | 3.53 · 0.63 · 0.63 | None |
| | `atomic` | 0.14 · 0.15 · 0.15 | 2.37 · 0.41 · 2.69 | None |
| C4 unhappy provider | `redis_lua` | 0.15 · 0.13 · 0.12 | 6.89 · 5.95 · 6.30 | None; 5 · 5 · 4 late or refunded |
| | `atomic` | 0.15 · 0.12 · 0.15 | 6.00 · 6.30 · 6.26 | None; 7 · 5 · 2 |
| C5 `expiry_worker` | `redis_lua` | 0.13 · 0.18 · 0.19 | 2.72 · 1.23 · 2.78 | None |
| | `atomic` | 0.14 · 0.09 · 0.11 | 1.19 · 1.09 · 1.08 | None |
| C6 lost webhooks | `redis_lua` | 0.16 · 0.12 · 0.15 | 2.37 · 4.28 · 5.59 | None; 1 · 4 · 2 late or refunded |
| | `atomic` | 0.14 · 0.14 · 0.17 | 4.52 · 4.15 · 4.46 | None; 5 · 3 · 3 |
| C7 `outbox_relay` | `redis_lua` | 0.15 · 0.14 · 0.15 | 0.06 · 0.06 · 0.07 | None; 0 · 1 · 0 events published twice, none missing |
| | `atomic` | 0.13 · 0.11 · 0.10 | 0.11 · 0.10 · 0.09 | None; no copies |

- "Until everything agreed" starts when the last buyer is done and the fault is over.
- In C6 (and all others) the provider is asked after 3 s instead of 60. Really it takes a minute longer.
- C1b's gap depends on where in its 5 s round the reconciler is, and Redis is back sooner than in C1.
- Drift was found only where data was really deleted. Lag, crashes and restarts never caused a false repair.

**Not shown:** nginx noticing a dead replica (Phase 8), the loss of Postgres, more load than this, and anything against the real Razorpay.

## Measured
| What | Result |
|---|---|
| Pause of a rebuild, 100 / 1,000 / 5,000 / 20,000 reservations | 0.08–0.13 / 0.39–0.45 / 1.9–2.0 / 7.4–8.0 s |
| Cost of the fence per `redis_lua` reserve | 0.55 ms (12.38 → 12.95 ms, 500 pairs). `atomic` as a control: 0.05 ms |
| The same in a burst of 400 (median of 10) | 2.45 → 2.53 s; within the spread |
| Outbox stream, 10,000 events | 4.4 MB |

Client and servers on one laptop, scratch Postgres in memory. Compare the pairs, not the absolute numbers.

## Test results
- **551 tests**, lint and types: passed before every commit. I ran the same lint, type check and tests as `make lint typecheck test`, but split into 10 parallel
  parts on scratch servers, so your dev database was not used.
- **Concurrency suite: 21 of 21 runs**, 179 tests each. The first round was 19 of 21: one test wanted "more than 20 checks" and got 19 or 20 on the loaded machine. No check in it found
  a false drift. The test now runs until it has enough; then the whole round was repeated.
- **Deliberate bugs: 72 of 72 caught**, 3 controls without a bug passed. Most are in the fence, the pause, the rebuild and the provider questions. In the first round three were not
  caught (two missing persister locks, a kept advisory lock), and one only by luck (`version` not raised); each now has a test.

## Commits
| Commit | Message |
|---|---|
| `0f4810c` | 71 - add stream positions, drift reports and the paused state, and keep secrets out of logged exceptions |
| `b565ed0` | 72 - refuse to save a reservation, checkout, release or payment if the stock was paused or replaced |
| `783630f` | 73 - find drift exactly: counters plus unapplied events, reservation by reservation, and naive's oversell |
| `e44230f` | 74 - rebuild a sale in Redis from what Postgres can prove: paused, checked again, under a new epoch |
| `5a2f9b6` | 75 - repair counters and status of the Postgres strategies, and only report naive, local_lock and oversold sales |
| `268dfa0` | 76 - ask the provider about unpaid orders whose hold has ended, also during a rebuild, and flag them after 48 hours |
| `19eac49` | 77 - add the reconciler and outbox_relay workers, POST /admin/reconcile, and their Compose services |
| `72b1669` | 78 - add make chaos: eight faults against a stack of its own, with free ports and a guard |
| `a6bbaa6` | 79 - record the chaos runs and measurements, finish ADR-0002, add ADR-0006 and the phase report |

## Try it
```
make migrate && make up && make seed
make burst STRATEGY=redis_lua
docker compose logs reconciler | tail
curl -s -X POST http://localhost:8000/admin/reconcile -H 'X-Admin-Token: dev-admin-token'
make chaos ARGS="C1b --strategy redis_lua"        # own stack, about a minute; removes itself
```

## Open
- **The manual Razorpay run, before Phase 9 (D51).** It has a new step 7b: a webhook that never comes, and the format of the payments-of-an-order answer.
- An event that cannot be applied still stops `stream_persister`. The reconciler reports it, a person must act.
- `outbox`, `processed_webhooks` and `drift_reports` are never cleaned up.
- For Phase 9: metrics for drift, the age of the lag and orders to review.

## Pull request
**Title:** `Phase 7: outbox relay, reconciliation, chaos tests`

```
## What
- reconciler: finds drift between Redis and Postgres exactly (counters + events not yet applied), pauses the
  sale, checks again and rebuilds it under a new epoch. Corrects counters of the Postgres strategies.
  naive, local_lock and oversold sales are only reported.
- Epoch fence: reserve, checkout, release and payment check epoch and pause in the transaction that saves.
- Lost webhooks: unpaid orders whose hold has ended are asked about at the provider, through the same code as
  webhooks. Marked for review after 48 h.
- outbox_relay: at least once, stable event_id, bounded stream.
- POST /admin/reconcile, make chaos (8 faults, own Compose project).

## Fixes in merged code
- Exceptions in the log contained local variables, among them the Razorpay key and webhook secrets.
- A payment in time was marked for refund if Redis had lost the hold and the sale was over.
- Checkout answered 404 for a hold that only the lost stream knew.

## Migration
One: stream_positions, drift_reports, new columns on sales and orders, one index. Run `make migrate`.

## Measured
39 chaos runs, 0 failed. Rebuild pause about 0.4 s per 1,000 reservations. The fence costs 0.55 ms per
redis_lua reserve.

## Decisions
ADR-0006; ADR-0002 and ADR-0004 updated. appendfsync stays `always`.

## Not included
nginx and the waiting room (Phase 8), Prometheus (Phase 9), refunds themselves. The manual Razorpay test-mode
run is still open.
```
