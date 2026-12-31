# ADR-0009: How the strategies are measured; the lease and the 35 seconds stay

Status: accepted (2026-12-28, Phase 9).

The numbers here come from the trial (one round, `benchmark/results/trial-*.json`). They decided two questions. The published ones are only in `docs/benchmarks.md`.

## Decision

### 1. The rules come before the results
- `benchmark/rules.py` says when a run does not count, and was committed before the first result. It looks only at the machine and the client: power, sleep, clock, other programs, the client's own limit,
  the wrong image. Slow, failed or oversold runs always count.
- A rejected run is repeated at most twice, stays in the file with its reason, and is listed. A valid run is never repeated, not even after an interruption.
- **Speed: the median of three. Correctness: the worst of three.** One oversold sale in three is a broken strategy, not an outlier.
- **Version 2:** the CPU use of the Docker engine is recorded by itself and no longer counts as another program. It carries every request, so version 1 would have rejected a run for being fast. This was noticed
  after a first trial; no run was rejected there, and nothing measured under version 1 is used.

### 2. A clock that is right
Durations use `CLOCK_MONOTONIC_RAW`. On the laptop used here the usual monotonic clock ran up to 9% slow, by a changing amount. Every run compares the clock with that of Windows.

### 3. The report is generated
`benchmark/report.py` writes `docs/benchmarks.md` and the table in the README from one result file; CI fails if either differs from it. No other text contains a benchmark number that is meant to be current.

### 4. The lease of `redis_lua` stays in Postgres
This is decision [D50](README.md#idempotency). Rule, fixed beforehand: below 1.5 times the speed without it, the question is closed; otherwise it still stays, and the gain is recorded as a reason for a new design.

Without the lease, `redis_lua` was 1.59 times as fast in S3 and 1.12 times in S2 ([measured](../experiments.md#the-trial-the-lease-and-the-35-seconds)).

**So S3 is above the limit, and the lease stays anyway.** The rebuild of Redis needs the stored `201`: it proves a reservation that Redis and the stream may both have lost (ADR-0006). Without it, a crash of Redis
could sell a promised unit twice. In a whole journey the gain is small, because checkout and payment take most of the time.

**What a new design would have to do:** keep the proof somewhere that survives the loss of Redis, without two Postgres transactions per reserve. One idea, not tested: only the winners write to Postgres, since most
requests of a burst are refused and need no proof. The key check of the refused ones would then have to move into the Lua script. That is a new protocol with its own crash tests, not a tuning step.

### 5. nginx goes on waiting 35 s
Rule, fixed beforehand: twice the slowest healthy answer, but if that is 25 s or more, 35 s stays.

The slowest healthy answer took 22.5 s ([measured](../experiments.md#the-trial-the-lease-and-the-35-seconds)), and twice that is 45 s. **35 s stays**, still longer than the API's own 30 s for a database connection. A shorter limit would cut off buyers who are being served. The price is known: a request that meets a frozen container
waits 35 s for its `504` (ADR-0008).

## Alternatives
- **Remove outliers, or repeat slow runs.** Then the person who measures picks the result.
- **Move the lease to Redis now.** Up to 1.6 times faster in a burst, and it loses the proof.
- **A rented server.** Fewer disturbances, but it costs money and others could not repeat it as easily.

## Consequences
- The client, the containers and the databases share one laptop. The numbers compare the strategies with each other; they do not say what a server reaches.
- Every change of a rule, or of the code that is measured, means measuring again.
- **After the measured commit `ea54096`, only comments and docstrings changed in five measured files:** `app/main.py`, `app/observability/metrics.py`, `app/services/idempotency.py`, `app/services/invariants.py` and the `Dockerfile`. The code itself is the same:
  the parsed Python and the Dockerfile without its comments were compared. `report.py --check` still names these files, because it compares whole files.
- In a burst, most of the latency is waiting in a queue. What one buyer feels is in S2.
- The comparison without the lease used 10 users in S2, the trial and the final measurement choose their own number. The decision does not depend on it: S3 alone is above the limit.
