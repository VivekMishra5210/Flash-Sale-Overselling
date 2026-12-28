# FlashGuard

A backend for flash sales: two thousand buyers at the same moment, a hundred units. It never sells a unit twice, not even when requests are repeated, payments arrive late, or Redis loses its data. The proof is a measurement
that you can repeat: six ways to take a unit from the stock, under the same load.

**Payments run against a mock gateway. No real payment provider is connected.**

<!-- benchmarks:start -->
| Strategy | Always correct? | Units oversold, [1 container](docs/benchmarks.md#s1) | Units oversold, [3 containers](docs/benchmarks.md#s3) | Burst, 1 container: answers/s | Burst, 3 containers: answers/s | [Journey](docs/benchmarks.md#s2): purchases/s | Journey: p95 of a reserve |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `naive` | **no** | 1,670 | - | 155.9 | - | - | - |
| `local_lock` | **no** | 0 | 174 | 228.6 | 467.5 | - | - |
| `pessimistic` | yes | 0 | 0 | 289.9 | 609.0 | 37.4 | 922 ms |
| `atomic` | yes | 0 | 0 | 296.1 | 587.0 | 38.2 | 782 ms |
| `optimistic` | yes | 0 | 0 | 218.2 | 295.8 | - | - |
| `redis_lua` | yes | 0 | 0 | 232.6 | 589.6 | 30.8 | 467 ms |

Burst: 2,000 buyers at the same moment for 100 units. Journey: 25 buyers reserve, check out and pay without a pause.
Speeds are the median of 3 runs; for correctness the worst run counts. ⚠ = the fastest run was more than 1.5 times as fast as the slowest. - = not tested.
Client, API, Postgres and Redis shared one laptop (AMD Ryzen 7 7840HS w/ Radeon 780M Graphics, 16 threads, 7.4 GB for all of them). Compare the strategies with each other, not with other systems.
Source: [`bench-20261228T021257Z.json`](benchmark/results/bench-20261228T021257Z.json), commit `ea54096`. All runs: [docs/benchmarks.md](docs/benchmarks.md).
<!-- benchmarks:end -->

**What the table shows**
- **`atomic` is the one to start with.** One conditional `UPDATE` in Postgres never oversold, and nothing was clearly faster in a burst.
- **`redis_lua` is not the fastest here.** With one container it is slower in a burst than `atomic` and `pessimistic`, partly because every request still needs a lease in Postgres ([measured in ADR-0009](docs/decisions/0009-measuring.md)). With three containers these three are about
  equal. In a steady stream of purchases it completes fewer of them, but a reserve waits less.
- **`local_lock` looks correct in a burst on one container** and oversells with three. That is why it is dangerous.
- With one container the limit is the API: its single Python process uses almost a whole core (less with `local_lock`, where requests wait for the lock), while Postgres and Redis have time left.

## The problem

The obvious code reads the stock, checks it, and writes it back. Two buyers who do this at the same time both see the last unit:

```mermaid
sequenceDiagram
    participant A as Buyer A
    participant S as Stock (1 unit)
    participant B as Buyer B
    A->>S: How many are left?
    S-->>A: 1
    B->>S: How many are left?
    S-->>B: 1
    A->>S: Take one, write 0
    S-->>A: Reserved
    B->>S: Take one, write 0
    S-->>B: Reserved
    Note over A,B: One unit, two buyers. The counter says 0 and looks right.
```

A test with one buyer after the other never finds this. The counter does not show it either, so the check here compares it with the reservations themselves.

| Strategy | How it takes a unit | |
|---|---|---|
| `naive` | Read, check in Python, write | Oversells. It is here to show the bug |
| `local_lock` | The same behind a lock in the API's own process | Oversells with more than one container, and can lose returned units even with one |
| `pessimistic` | `SELECT … FOR UPDATE`: one after the other | Correct |
| `atomic` | One `UPDATE … WHERE available >= n` | Correct, and the simplest |
| `optimistic` | Try, and start again if somebody was faster | Correct, but buyers may be told to try again |
| `redis_lua` | One Lua script in Redis; Postgres follows through a stream | Correct, and by far the most work |

## Architecture

```mermaid
flowchart LR
    buyers([Buyers]) --> nginx --> api["API<br/>1 to 3 containers"]
    api --> pg[("PostgreSQL")]
    api --> redis[("Redis")]
    api <--> mock["Mock payment<br/>gateway"]
    workers["6 workers: start and end sales, admit buyers,<br/>expire holds, save the stream,<br/>publish events, repair"] --> pg
    workers --> redis
```

Python 3.12, FastAPI, PostgreSQL 16, Redis 7, nginx, Prometheus, Grafana, Docker Compose. More in [docs/architecture.md](docs/architecture.md).

## What can go wrong, and what happens then

| Problem | Answer |
|---|---|
| Two buyers want the last unit | Check, limit per customer and stock change are one step in one store |
| A buyer reserves and leaves | The hold ends by the clock of the database. A worker returns the unit; if it is late, no answer is wrong |
| A request is sent twice | An idempotency key: the same answer, no second reservation |
| A payment is reported twice, late, or with a wrong amount | Every webhook is checked against the order. Money ends on a paid order that has its units, or is marked for refund |
| A payment is never reported | The reconciler asks the gateway |
| Redis crashes | Its log on the disk is written before each answer |
| Redis loses everything | The sale closes, is rebuilt from the promises in Postgres, and goes on |
| An API container or a worker is killed | Every step can be repeated. nginx uses the other containers |
| Far more buyers than the API can serve | A waiting room with signed places lets them in at a fixed rate |

`make chaos` causes the crashes during a running sale and then checks every rule. The rules are listed in [docs/architecture.md](docs/architecture.md#what-must-always-be-true).

## Try it

You need Docker with Compose, `make`, `git` and [uv](https://docs.astral.sh/uv/getting-started/installation/). On Windows use WSL 2. The first start downloads and builds images.

```bash
git clone https://github.com/VivekMishra5210/Flash-Sale-Overselling.git
cd Flash-Sale-Overselling
```

<!-- quickstart:start -->
```bash
make up                           # PostgreSQL, Redis, API, workers, mock gateway
make migrate seed                 # tables and a demo sale with 100 units
make burst STRATEGY=naive         # 2,000 buyers at once: oversold
make burst STRATEGY=atomic        # the same load: exactly 100
make burst STRATEGY=redis_lua     # the same again, with the stock in Redis
```
<!-- quickstart:end -->

| Then | |
|---|---|
| `make observe` | The dashboard below, on http://localhost:3000 |
| `make scale` | Three API containers behind nginx, on port 8080 |
| `make chaos` | Crashes during a sale |
| `make test` | All tests, against real Postgres and Redis (needs `make up`) |
| `make bench-all && make report` | The whole measurement and the table above. One to two hours in which the computer does nothing else |
| `make down` | Stop everything; the data stays |

A GitHub workflow reads the commands of the second block out of this page and runs them on a clean Linux machine. **Not tested: macOS, and Windows without WSL.**

![The dashboard during a sale: stock, requests, response times, connections](docs/images/dashboard.png)

*A sale of 300 units on the dashboard. The numbers in the picture are an example, not a benchmark.*

## Decisions and their price

| Decision | Price | |
|---|---|---|
| One interface for all strategies; the service owns the transaction | The interface has to fit Postgres and Redis | [ADR-0001](docs/decisions/0001-inventory-strategy-pattern.md) |
| With `redis_lua`, Redis owns the stock and Postgres follows | Two stores to keep in agreement, one more worker, one more kind of repair | [ADR-0002](docs/decisions/0002-redis-owns-the-stock.md) |
| Idempotency in the same transaction where possible, a lease where not | A key row for every request, also for refused ones | [ADR-0003](docs/decisions/0003-idempotency.md) |
| A webhook is a claim, not a fact | More cases to handle than "paid" and "failed" | [ADR-0004](docs/decisions/0004-late-payments.md) |
| Holds end by the clock, and a ledger explains every counter | One more row per change | [ADR-0005](docs/decisions/0005-hold-lifecycle-and-ledger.md) |
| Differences are found by calculation, and repaired under a new epoch | One more check in every reserve of `redis_lua` | [ADR-0006](docs/decisions/0006-reconciliation-and-outbox.md) |
| Places in the queue are signed, so a crash cannot lose them | A pause after a loss, until everybody has come back | [ADR-0007](docs/decisions/0007-waiting-room.md) |
| Merchants are kept apart twice; three containers are an extra | A filter in the session that new code has to satisfy | [ADR-0008](docs/decisions/0008-merchants-and-scaling.md) |
| The rules for a valid measurement were written before the results | Runs that have to be repeated | [ADR-0009](docs/decisions/0009-measuring.md) |

## Limits
- Buyers are not verified: `X-Customer-Id` is believed, so one person can use many ids. A shop would have to sign them.
- Everything runs on one computer. Losing Postgres is not covered; that needs a replica and backups.
- Refunds are announced as an event, not carried out.

## What I would change for 100 times the load
None of this is built or measured.
1. **Refuse without Postgres.** In a flash sale most buyers get nothing, and each refusal costs a stored answer. With `redis_lua` the check of a repeated request could move into the script, and only winners would write to Postgres. That needs a
   new proof for the case that Redis loses its data ([ADR-0009](docs/decisions/0009-measuring.md)).
2. **Split the stock of one sale** into several parts, each with its own row or key, so that buyers do not all wait for the same one. The price: the last units are harder to find.
3. **One stream and one persister per group of sales** instead of one for all.
4. **A replica for Postgres and for Redis,** and API containers on several machines behind a real load balancer.
5. **The waiting room at the edge,** so that waiting buyers never reach the API.
6. **Signed customer ids and a rate limit for buyers.** At this size, bots are the normal case.

## Licence
[MIT](LICENSE)
