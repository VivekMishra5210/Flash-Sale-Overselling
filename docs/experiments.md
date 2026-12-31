# Experiments

Measurements and fault tests that were made while FlashGuard was built, in order of time. They explain the [decisions](decisions/). The current benchmark of all strategies is in [benchmarks.md](benchmarks.md); these numbers are older, and
the code has changed since.

> **Warning: the clock.** Up to and including 2026-12-25, times were measured with a clock that runs too slowly on this laptop. **These durations are too short and these rates too high.** The error was about 4% on 2026-12-25 and 9.3% on
> 2026-12-26. It is not constant, so the numbers cannot be corrected afterwards. Comparisons within one session remain valid. Measurements from 2026-12-26 on use a clock that is right. [More about it](#the-clock).

Everything ran on one laptop (Ryzen 7 7840HS, WSL2) that also ran the client.

| Date | Experiment |
|---|---|
| 2026-12-23 | [What idempotency costs](#what-idempotency-costs) · [The journey with an unhappy provider](#the-journey-with-an-unhappy-provider) |
| 2026-12-24 | [`atomic` against `redis_lua`](#atomic-against-redis_lua) · [Processes killed during a sale](#processes-killed-during-a-sale) |
| 2026-12-25 | [Chaos, 39 runs](#chaos-39-runs) · [What repair and its safety cost](#what-repair-and-its-safety-cost) · [`local_lock` on three containers](#local_lock-on-three-containers) · [One container against three](#one-container-against-three) · [A container killed, stopped or frozen](#a-container-killed-stopped-or-frozen) · [10,000 buyers in one waiting room](#10000-buyers-in-one-waiting-room) · [Chaos, 66 runs](#chaos-66-runs) · [What merchants and the waiting room cost](#what-merchants-and-the-waiting-room-cost) |
| 2026-12-26 to 28 | [The clock](#the-clock) · [The rules for a valid run, version 2](#the-rules-for-a-valid-run-version-2) · [The trial](#the-trial-the-lease-and-the-35-seconds) · [Three measurements](#three-measurements) |
| All | [Tests and deliberate bugs](#tests-and-deliberate-bugs) |

## What idempotency costs
Measured 2026-12-23. Decision: [ADR-0003](decisions/0003-idempotency.md).

2,000 simultaneous buyers, 100 units, pool of 20, one API container. Seconds until the last answer, three runs each, measured by the
client on the development machine. These are sanity checks, not benchmarks: identical code varied by up to about
1 s between runs.

| Strategy | Before idempotency | Every answer stored | Final: a known `SOLD_OUT` is stored with one `INSERT` (D31) | Median, before → final |
|---|---|---|---|---|
| `naive` | 10.94 · 12.35 · 11.75 | 15.25 · 16.14 · 14.80 | 16.56 · 15.43 · 14.12 | 11.75 → 15.43 (+31%) |
| `local_lock` | 7.31 · 7.40 · 10.97 | 13.37 · 14.61 · 14.79 | 11.22 · 10.82 · 10.65 | 7.40 → 10.82 (+46%) |
| `pessimistic` | 7.01 · 7.28 · 6.85 | 11.29 · 9.27 · 10.20 | 8.00 · 7.93 · 8.00 | 7.01 → 8.00 (+14%) |
| `atomic` | 6.83 · 6.85 · 7.06 | 9.46 · 9.74 · 9.95 | 7.88 · 8.16 · 8.10 | 6.85 → 8.10 (+18%) |
| `optimistic` | 8.59 · 8.99 · 9.10 | 11.70 · 11.82 · 11.86 | 10.06 · 11.21 · 10.26 | 8.99 → 10.26 (+14%) |

- **Correctness did not change.** The four other strategies sold exactly 100 units in every run. `naive` oversold every time: by 1602,
  1713 and 1656 units before, by 1641, 1720 and 1567 at the end.
- The difference covers all of idempotency (key, answer, commit for every request), not only `SOLD_OUT`.
- `local_lock` pays most: the extra statements run while it holds its one lock per sale.

**With every request sent three times** (`--duplicates 3`, 6,000 requests, one run each):

| Strategy | Reservations | Replayed answers | Requests with different answers | Seconds |
|---|---|---|---|---|
| `naive` | 1743 (oversold) | 4000 | 0 | 37.20 |
| `local_lock` | 100 | 4000 | 0 | 32.21 |
| `pessimistic` | 100 | 4000 | 0 | 27.03 |
| `atomic` | 100 | 4000 | 0 | 28.05 |
| `optimistic` | 100 | 3940 (60 conflicts, which are not stored) | 0 | 30.87 |

## The journey with an unhappy provider
Measured 2026-12-23. Decision: [ADR-0004](decisions/0004-late-payments.md).

**In the test suite** (`tests/integration/test_journey.py`): 70 buyers, 30 units, holds of 2 s, 30% failed attempts, 20% doubled webhooks, 25% of
webhooks 3 s late, so after the hold. Every checkout is sent twice at once. The expiry worker is the real one, in its own process, as in
production. One run each; the numbers vary between runs.

| Strategy | Captured / failed payments | Webhooks doubled / late | Orders paid / to refund / unpaid | Returned units lost | Invariants |
|---|---|---|---|---|---|
| `pessimistic` | 43 / 17 | 10 / 14 | 30 / 13 / 4 | 0 | all hold |
| `atomic` | 42 / 17 | 10 / 14 | 30 / 12 / 4 | 0 | all hold |
| `optimistic` | 47 / 18 | 11 / 14 | 30 / 17 / 10 | 0 | all hold |
| `local_lock` | 32 / 14 | 9 / 13 | 15 / 17 / 3 | **15 of 30** | **I2 and I5 violated, as expected** |

**`local_lock` is expected to fail here**, as `naive` is expected to oversell. Its lock exists only inside the API process, so it does not
stop the expiry worker. A reserve reads the counters, the worker returns units, and the reserve writes its old numbers back: the units stay
counted as held, but nobody holds them. They are lost, not sold twice, and every captured payment is still accounted for. The test asserts
exactly this: at least one unit lost, and I2 and I5 violated and nothing else. As in the `naive` tests, a pause (100 ms) between the read
and the write makes sure that the two overlap; without it the loss is rare, so the number of lost units says nothing about a real sale.
Ten more runs lost 14 to 16 units each, always with the same two violations; two more runs of each correct strategy lost none.

At first this test ran expiry inside the API process, and there it shared the lock. That hid the problem and was corrected.

`optimistic`: one more buyer got `410 HOLD_EXPIRED` at checkout, because its retries took longer than these very short holds, and 5
webhooks were refused with `503` and accepted when repeated.

**On the real containers**, over HTTP, with the real expiry worker and a database of its own (holds of 5 s, 20% of webhooks 8 s late):

| | `atomic`, 200 buyers, 80 units | `naive`, 100 buyers, 20 units |
|---|---|---|
| Captured payments | 96 | 85 |
| → on paid orders / marked for refund / lost | 79 / 17 / **0** | 85 / 0 / 0 |
| Failed attempts recorded | 43 of 43 | 38 of 38 |
| Units sold | 79 of 80 | **85 of 20** |
| Server errors | 0 | 0 |
| Invariants | I1–I7 hold | I1, I2, I5 violated, as expected |

**The same test with `redis_lua`** (2026-12-24), with the persister as another process.
One run: 40 captured and 17 failed payments, 10 webhooks doubled, 14 late; 30 orders
paid, 10 to refund, 5 unpaid. All 30 units sold, no payment lost, all invariants and R1 hold.

## `atomic` against `redis_lua`
Measured 2026-12-24. Decision: [ADR-0002](decisions/0002-redis-owns-the-stock.md).

2,000 different buyers at once, one API container, `DB_POOL_SIZE` 20, on one laptop (Ryzen 7 7840HS, WSL2) that also ran the client. Three rounds in rotating order, after a
warm-up each time. Every run ended with all invariants holding. Seconds until the last answer:

| | `atomic` | `redis_lua`, `always` | `redis_lua`, `everysec` |
|---|---|---|---|
| **100 units**: 100 buy, 1,900 are refused | 7.54 · 7.76 · 7.68 | 9.68 · 10.38 · 9.45 | 9.68 · 9.54 · 9.29 |
| median | **7.68 s** (260/s) | 9.68 s (207/s) | 9.54 s (210/s) |
| **2,000 units**: everyone buys | 16.26 · 16.87 · 16.45 | 12.91 · 12.86 · 13.51 | 13.11 · 12.70 · 12.85 |
| median | 16.45 s (122/s) | 12.91 s (155/s) | **12.85 s** (156/s) |

**`redis_lua` is slower in the typical flash sale**, where most buyers are refused (26% longer with `always`), and faster when most succeed (22% shorter).

**Where the time goes.**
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

**What follows, and what does not.** Keep `always`: here it costs next to nothing. `redis_lua` could gain most from fewer Postgres transactions per reserve (D44) and from a sold-out check before Postgres. With several API containers the Python limit moves, and the picture may change. That was not measured here; [benchmarks.md](benchmarks.md) does it.

**Was the client the limit?** Checked on 2026-12-25: `burst.py` could send only about 520 requests/s (517–524 in three runs, 2,000 requests, against an nginx that returns a constant `409`). The runs above reached at most 260/s with the API
process 82–98% busy, so their conclusions stand.

## Processes killed during a sale
Measured 2026-12-24.

**On the real containers**, `docker kill` during one sale: 2,300 buyers, 2,000 units, about 125 new buyers per second. The persister was set to a slow
pace (one round per second, 100 events), so that events were waiting. A buyer without an answer repeats the request with the same key.

| After | Killed | State at that moment |
|---|---|---|
| 4.1 s | `stream_persister` | 313 buyers had an answer, 259 reservations were in Postgres |
| 12.0 s | `api` | 725 buyers had an answer, but Redis had already given away 743 units |
| 30.9 s | `redis` | 968 answers; restarted from its AOF |
| 42.3 s | – | Every buyer has an answer |

178 requests got no answer, 48 were told to wait for the lease, 28 got `503`. Result: **2,000 units, 2,000 different reservations in the answers, 2,000 rows in Postgres, I1–I7 and R1
hold.** One run. It shows that AOF works after a killed process, not after a power cut.

`tests/integration/test_crashes.py` repeats this with real processes on every test run (API and persister, twice each). It moves the 30 s lease forward instead of waiting.

## Chaos, 39 runs
Measured 2026-12-25. Every scenario 3 times, 0 failed. Decision: [ADR-0006](decisions/0006-reconciliation-and-outbox.md). What each scenario does: [architecture.md](architecture.md#faults-on-purpose).

60 units, 150 buyers within 6 s. Raw data: [`chaos-20261225T125428Z.json`](../benchmark/results/chaos-20261225T125428Z.json). Times are the three runs, in seconds.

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

**Not shown:** nginx noticing a dead replica ([below](#a-container-killed-stopped-or-frozen)), the loss of Postgres, more load than this, and anything against a real payment gateway.

## What repair and its safety cost
Measured 2026-12-25. The fence is the check of epoch and pause in every save ([ADR-0006](decisions/0006-reconciliation-and-outbox.md)). The pauses are from 3 runs each, the provider not counted. The cost of the fence is a median, old and new code taking turns.

| What | Result |
|---|---|
| Pause of a rebuild, 100 / 1,000 / 5,000 / 20,000 reservations | 0.08–0.13 / 0.39–0.45 / 1.9–2.0 / 7.4–8.0 s |
| Cost of the fence per `redis_lua` reserve | 0.55 ms (12.38 → 12.95 ms, 500 pairs). `atomic` as a control: 0.05 ms |
| The same in a burst of 400 (median of 10) | 2.45 → 2.53 s; within the spread |
| Outbox stream, 10,000 events | 4.4 MB |

Client and servers on one laptop, scratch Postgres in memory. Compare the pairs, not the absolute numbers.

## `local_lock` on three containers
Measured 2026-12-25, without an artificial delay.

2,000 buyers, 100 units, 10 bursts. **It oversold in 10 of 10.** Units sold too many: 193 · 194 · 186 · 192 · 188 · 194 · 193 · 165 · 191 · 176. So nearly three times the stock: each container has a lock of its own.
A run with an artificial delay was not needed.

## One container against three
Measured 2026-12-25, behind nginx. Decision: [ADR-0008](decisions/0008-merchants-and-scaling.md).

2,000 buyers at once. Requests per second, median of 3 (all three runs). Every run was correct.

| Strategy | Units | 1 container | 3 containers | Factor |
|---|---|---|---|---|
| `atomic` | 100 | 238 (238, 248, 218) | 475 (496, 475, 470) | 2.0 |
| `redis_lua` | 100 | 194 (197, 194, 170) | 487 (491, 487, 448) | 2.5 |
| `atomic` | 2,000 | 108 (109, 108, 106) | **128** (128, 125, 128) | **1.2** |
| `redis_lua` | 2,000 | 128 (128, 130, 109) | **304** (316, 304, 284) | **2.4** |

- **Most buyers refused (100 units):** the strategies are equal on three containers (475 and 487; the runs overlap). On one, `redis_lua` is slower, as [before](#atomic-against-redis_lua).
- **Everybody succeeds (2,000 units):** `atomic` hardly gains anything. Every success needs the same row in Postgres, and more containers only wait together: each used 0.45 of a core. `redis_lua` has no
  such row, and its containers were busy (1.0 core).
- **Three containers never gave three times as much.** Postgres did not use a full core (0.5–0.65). What limits the rest was not found out; with 100 units the containers were busy.
- **nginx costs nothing measurable:** one container directly 240 · 194 · 110 · 125, through nginx 238 · 194 · 108 · 128.

**Was the client the limit? No.** Alone it reached 1,946–1,964 per second with 4 processes; the runs used at most 25% of that. With 8 processes the medians stayed the same (489 · 494 · 127 · 304). The busiest client
process used 37% of a core.

**Postgres connections:** 71 at most, one of them the measuring script's. Calculated: 70.

## A container killed, stopped or frozen
Measured 2026-12-25, one of three containers behind nginx.

Three runs each, 213 or so requests per run. "Waited" is the time until the final answer, repeats included.

| | Strategy | Nobody could buy for | Longest wait of a buyer | Requests over 1 s | `502`/`504` seen by buyers |
|---|---|---|---|---|---|
| **C3k** `docker kill` | `redis_lua` | 0.24 · 0.26 · 0.24 s | **28.73** · 0.05 · 0.09 s | 1 · 0 · 0 | 1 · 0 · 0 |
| | `atomic` | 0.28 · 0.24 · 0.24 | 0.05 · 0.10 · 0.08 | 0 · 0 · 0 | 0 · 0 · 0 |
| **C3s** `docker stop` | `redis_lua` | 0.23 · 0.26 · 0.26 | 0.06 · 0.09 · 0.07 | 0 · 0 · 0 | 0 · 0 · 0 |
| | `atomic` | 0.22 · 0.27 · 0.25 | 0.21 · 0.08 · 0.22 | 0 · 0 · 0 | **1** · 0 · 0 |
| **C3f** `docker pause`, 45 s | `redis_lua` | 0.23 · 0.27 · 0.26 | **35.18 · 35.18 · 35.16** | 2 · 5 · 1 | 2 · 2 · 1 |
| | `atomic` | **5.02** · 0.26 · 3.69 | **35.31 · 35.29 · 35.30** | 3 · 1 · **96** | 6 · 1 · **29** |

(With five probe buyers, each buying four times a second, a gap of 0.25 s means no gap.)

- **A frozen container is the bad case.** Whoever meets it waits 35 s. In one run 28 reserves and a checkout did. Most likely it froze while holding the stock's row lock; everybody waited until Postgres ended that
  transaction after 5 s, and meanwhile nginx had no reason to avoid the frozen container.
- **28.7 s after a kill** is the idempotency lease of the request that died (30 s, ADR-0003). It also happened without nginx, in 3 of 6 runs of C3. It keeps a unit from being taken twice, but the buyer waits.
- **`docker stop` was not quite free of errors:** one `502`/`504` in six runs. None had been expected. The buyer's repeat succeeded at once.
- In 18 runs no sent `POST` reached a second container.

## 10,000 buyers in one waiting room
Measured 2026-12-25. Decision: [ADR-0007](decisions/0007-waiting-room.md).

`redis_lua`, three containers, 50 admitted per second, one connection per buyer. One run of about four minutes; a trial run before it gave the same picture.

| | Result |
|---|---|
| Polls per second | 334 before the start, 312 during the sale, 729 in the busiest second |
| Counted by nginx / by the buyers | 66,358 / 66,317 requests; the rest are nginx's health checks and the status queries of the measurement |
| Answer to a poll | median 2.2 ms, p99 7.4 ms, longest 96 ms (52,695 polls) |
| Admitted per second | 48.3 of 50 |
| Until an admitted buyer knew it | median 0.8 s, p99 3.1 s, longest 3.4 s |
| Reserve, meanwhile | median 15 ms, p99 35 ms (3,622) |
| Postgres transactions per second | 12.5 with nobody there, 13.6 with only polls. The polls themselves cause none (tested with a statement counter) |
| CPU, only polls | 0.28 of a core per API container, nginx 0.09, Redis 0.05 |

507 polls per second had been calculated. Now nobody asks before their turn can come, so it is less, although the longest pause went down from 60 to 30 s. **100,000 buyers were not measured.**

Before that, a dummy that did nothing else was tried: one Python process answered 2,050–2,070 polls per second with 100 connections and 1,180 with 400.

## Chaos, 66 runs
Measured 2026-12-25, 0 failed.

All 13 scenarios three times, with `redis_lua` and, where it applies, `atomic`. Raw data: [`chaos-20261225T221555Z.json`](../benchmark/results/chaos-20261225T221555Z.json). Besides C3 behind nginx, these were new:

| | Strategy | Result |
|---|---|---|
| **C1q** Redis and its data deleted while buyers queue | `redis_lua` | Stock rebuilt, nobody admitted for 37 s, then in the old order |
| **C8** `admitter` killed for 8 s | both | Longest pause in admission 9.6–11.2 s, no wave afterwards |

After the wipe in C1q, buyers were admitted again after 37.8 · 37.2 · 37.0 s, in the right order.

## What merchants and the waiting room cost
Measured 2026-12-25: the second filter between merchants, the rate limit and the waiting room ([ADR-0007](decisions/0007-waiting-room.md), [ADR-0008](decisions/0008-merchants-and-scaling.md)).

Old and new code, taking turns: **0.98 ms more per reserve with `atomic`** (9.21 → 10.17 ms), **0.83 ms with `redis_lua`** (9.75 → 10.56 ms). Bursts of 400: 2.72 → 3.07 s and 2.35 → 2.63 s, so 12–13% longer. This is
everything together; the parts were not measured separately.

## The clock

**Found on 2026-12-25.** Every 30 s the wall clock moved about 1.35 s forward, because WSL's monotonic clock runs too slowly. One admitter test failed under load because of it. The product is
not affected: one clock decides, and a jump admits at most one second's worth. **All durations measured on this laptop are about 4% too short**, earlier ones probably too. Comparisons hold.

**Measured again on 2026-12-26: the error is not 4%, and it changes.** Over 99 s, compared with the clock of Windows, Python's `monotonic()` was **9.3% short**. The day before it was about 4%. The kernel's
setting `tick` is 9000 instead of 10000, so something slows this clock on purpose; the cause was not found. `CLOCK_MONOTONIC_RAW` agreed with Windows to four digits (ratio 1.0000).

All durations since then use `CLOCK_MONOTONIC_RAW`, which [is not subject to these adjustments](https://man7.org/linux/man-pages/man2/clock_gettime.2.html).
Each run also compares it with Windows and stores the difference ([the rules](../benchmark/rules.py)).
- Rejected: multiplying by a factor. The error was 4% one day and 9% the next.
- Locust uses the wrong clock inside, so our Locust file measures the times itself.
- **The older numbers on this page stay as they are, and do not appear in the README.**
- Timers inside the containers (a 5 s limit, say) still run up to 10% long. That is stated, not repaired. The kernel's clock settings were not changed: others who run this do not have that fix.

## The rules for a valid run, version 2
The rules are in [`benchmark/rules.py`](../benchmark/rules.py), the reasons in [ADR-0009](decisions/0009-measuring.md).

**Version 2 (2026-12-27, before the final measurement):** the Docker engine no longer counts as "something else". It passes on every request between the client and the containers, so it works
more the faster a strategy is; version 1 would have rejected a run *because* it was fast. Its CPU use is measured by itself and stored with every run (`other_cores.docker`). The limit of 15% is unchanged and still covers everything
else on Linux and Windows. If the engine's use cannot be read, it counts as another program, the strict side. It was noticed in the first trial
(2026-12-26), so *after* seeing results: no run was rejected there, but the fastest one on three containers came to 14.1%. That trial finished; its result file was deleted too early, so it was repeated in full, and nothing measured
under version 1 is used. **Memory** of Linux and Windows is recorded with every run too (since 2026-12-28). It is no reason to reject a run.

**An interrupted measurement continues.** Every run is on the disk as soon as it is over, also in the search for the number of users and in the check of the client. `--resume FILE` makes again only the
run that was cut off, of which nothing was written. A finished valid run is never repeated, so nobody can pick the better one of two. Rejected runs still count towards the limit of repeats. It refuses a file of another commit, other rules
or other changed files. `docs/benchmarks.md` says when a measurement was interrupted. Tested with a real `SIGKILL` of the runner against a stand-in for the containers; and on 2026-12-27 with the real containers: killed twice, once in the search and once
between two runs. Both times everything finished before was unchanged, no client was left running, and the measurement went on to its end.

## The trial: the lease and the 35 seconds
Measured 2026-12-27, one round, no run rejected. Decision: [ADR-0009](decisions/0009-measuring.md). Raw data: `benchmark/results/trial-*.json`.

**`redis_lua` with and without its lease in Postgres.** Measured against a throwaway copy without the lease and without the stored `201`, so this is the **most** that a move could gain. Order: with, without, without, with.

| | With the lease | Without | Without ÷ with (means) |
|---|---|---|---|
| S3, 2,000 buyers, three containers: requests/s | 619.3 · 622.0 | 983.4 · 986.0 | **1.59** |
| S2, 10 users, one container: journeys/s | 34.7 · 33.9 | 37.2 · 39.3 | 1.12 |
| S2, 10 users: p95 of a reserve, ms | 129.7 · 137.8 | 76.3 · 70.2 | 0.55 |

Time inside the two lease transactions, as a share of the server's time for all requests (trial): S1 30%, S2 14%, S3 21%. It includes waiting for a connection.

**The slowest healthy answer.**

| Without any fault | Slowest answer |
|---|---|
| S4, 5,000 buyers, one container (`redis_lua`) | 20.5 s |
| 2,000 buyers for 2,000 units, three containers (`optimistic`) | 22.5 s |

Twice 22.5 s is 45 s.

**The rest of the trial**
- All four correct strategies kept every invariant. `naive` oversold 1,614 units in S1, `local_lock` 169 on three containers. S2 runs with 25 users in the trial; the final measurement looked for its number again.
- Memory: at least 3,940 MB of Linux and 2,563 MB of Windows stayed free in the trial's 18 runs.
- The first try of the full-sale run crashed because of a mistake in the throwaway script, before any result. It was corrected and run once.

## Three measurements
Every strategy in every scenario, three times. **Only the third is current**; it is the one in [benchmarks.md](benchmarks.md). All result files stay in [`benchmark/results/`](../benchmark/results/).

**The first measurement (2026-12-27):** 54 of 54 runs valid, none rejected, not interrupted, in 74 minutes instead of the expected two hours. Memory was lowest on Windows, at 1,388 MB free.
The concurrency suite passed 20 of 20 before it, on the same commit, in four lanes with databases of their own.

**A bug found after it:** nginx wrote the tickets of buyers into its log when it refused a poll (`429`) or got no answer from the API (`502`, `504`). A ticket is the proof of a place in the queue. Logging had been switched off only
in the poll's own location, but nginx gives these answers from another one. Its test looked before nginx had written the line, so it passed almost always; it failed once here by luck. The new test waits, and fails with the old configuration
for `429` and `502`.
`infra/` is part of what was measured, so **everything is measured again**, although the fix only concerns the log. This was decided before the second result existed. The first file stays in the repo.

**The second measurement ([`bench-20261227T230933Z.json`](../benchmark/results/bench-20261227T230933Z.json), commit `30641a8`):** 54 of 54 runs valid, none rejected, 74 minutes. At least 3,662 MB of Linux and 1,258 MB of Windows stayed free.
**The same commit in a fresh clone:** 54 valid runs and one rejected; at least 3,067 and 456 MB free. The same strategies were correct and the same ones oversold. The medians were between 0.1% higher and 11.6% lower.

**A second bug, found in these results:** three of the 31 S3 runs did not use three containers. In one of each measurement a single container did all the work (`optimistic` 218.9/s, `pessimistic` 271.8/s), and these count as
valid. In the third, in the clone, nginx reached no container: 2,000 times `502`. It was rejected, but only by luck, for the CPU use of other programs; no rule looks at errors, on purpose.
- **Cause:** while containers are replaced, Docker's DNS now and then answers "server failure". nginx then keeps the old addresses and asks again only after `resolver_timeout`, 30 s by default
  ([source](https://github.com/nginx/nginx/blob/stable-1.30/src/http/modules/ngx_http_upstream_zone_module.c)). Until then healthy containers with new addresses get nothing. Reproduced in 2 of 30 starts, both right after such an answer.
- **Fix:** `resolver_timeout 1s`. A new test makes exactly one lookup fail; it fails with the old configuration.
- **The benchmark** now checks before a run with three containers that nginx reaches all of them, and stops otherwise. This looks at the state before the run and never at a result, so the rules stay at version 2.
- **Older results:** in every run behind D50, the trial and the [comparison of one container with three](#one-container-against-three), the load was even. They stand.

Because `infra/` and the benchmark changed, **everything was measured a third time**, here and in the clone, decided before the third result existed. No single run was taken out or replaced by hand. All files stay in the repo.

**The third measurement, the one in benchmarks.md ([`bench-20261228T021257Z.json`](../benchmark/results/bench-20261228T021257Z.json), commit `ea54096`):** 54 of 54 runs valid, none rejected, not interrupted, 75 minutes. No request without an answer or with a `5xx`, and an even load in all 15 runs with
three containers. At least 3,740 MB of Linux and 438 MB of Windows stayed free; other programs used at most 10.3% of the CPU.
**The same commit in a new clone** (no `.env`, own project name and ports): 54 of 54 valid, none rejected, at least 3,107 and 406 MB free. **Reproduced:** the same strategies are correct, the same ones oversell, and S2 found 25 users again.
The medians differ by at most 6.3% (`naive` in S1); 17 of 18 are within 5%.

## Tests and deliberate bugs
The concurrency suite was repeated to find tests that fail only sometimes. Then bugs were put into the code on purpose, to see whether a test catches each one. The counts of 2026-12-23 to 25 include tests of a provider for a real payment gateway, which was removed later.

| Date | All tests | Concurrency suite | Deliberate bugs |
|---|---|---|---|
| 2026-12-23, idempotency | 200 pass | 20 of 20 runs, 74 tests each | 10 of 10 caught |
| 2026-12-23, payments | 321 pass | 20 of 20 runs, 128 tests each | 31, all caught |
| 2026-12-24, `redis_lua` | 393 pass | 20 of 20 runs, 144 tests each | 36: one had no effect, the other 35 caught |
| 2026-12-25, repair | 551 pass | 21 of 21 runs, 179 tests each | 72 of 72 caught, 3 controls without a bug passed |
| 2026-12-25, waiting room | 678 pass | 20 of 20 runs | 66 of 67 caught, 27 of 27 controls passed |
| 2026-12-27, before the first measurement | | 20 of 20 runs | |

These are the final rounds. What went wrong before them:
- **Idempotency:** one bug, a missing row lock in the lease, was not caught at first; the test was too weak.
- **Payments:** in an earlier attempt with four parallel lanes only 7 of 20 runs passed, because together the lanes needed more than Postgres's 100 connections (no deadlocks). One bug (event id not checked) was not caught at first.
- **`redis_lua`:** 31 of the 35 were caught at first, and one more only because that version did not even run. Three real gaps got tests: how long Redis keeps reservations, a hold that ends during the provider call, a reset while the persister writes.
- **Repair:** the first round was 19 of 21: one test wanted "more than 20 checks" and got 19 or 20 on the loaded machine. No check in it found a false drift. Three bugs were not caught at first, and one only by luck; each now has a test.
- **Waiting room:** the bug that is not caught has no effect. Three more were not caught at first: two now have a test, the third sat in a check that could never be reached and was removed. Two tests also failed without any bug, because of the clock.
