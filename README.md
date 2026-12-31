# FlashGuard

[![CI](https://github.com/VivekMishra5210/Flash-Sale-Overselling/actions/workflows/ci.yml/badge.svg)](https://github.com/VivekMishra5210/Flash-Sale-Overselling/actions/workflows/ci.yml)

Two buyers look at the stock at the same moment, and both see the last unit. So both get it, and the shop has sold one unit twice.

FlashGuard is a backend for flash sales that prevents this. It has six ways ("strategies") to take a unit from the stock: four correct ones, and two that fail on purpose.
With the four correct ones, in every test here it never sold a unit twice. The tests include repeated requests, late payments, and a Redis that loses its data.

<!-- benchmarks:start -->
**2,000 buyers at the same moment, 100 units in stock: `naive` oversold 1,670 units in its worst run, and the 4 correct strategies oversold none in any run.**

| Strategy | Always correct? | Oversold, [1 container](docs/benchmarks.md#s1) | Oversold, [3 containers](docs/benchmarks.md#s3) | Answers/s, 1 container | Answers/s, 3 containers |
| --- | --- | --- | --- | --- | --- |
| `naive` | **no** | 1,670 | - | 155.9 | - |
| `local_lock` | **no** | 0 | 174 | 228.6 | 467.5 |
| `pessimistic` | yes | 0 | 0 | 289.9 | 609.0 |
| `atomic` | yes | 0 | 0 | 296.1 | 587.0 |
| `optimistic` | yes | 0 | 0 | 218.2 | 295.8 |
| `redis_lua` | yes | 0 | 0 | 232.6 | 589.6 |

All columns are from this burst; "always correct" counts every test in [docs/benchmarks.md](docs/benchmarks.md).
Speeds are the median of 3 runs; for correctness the worst run counts. ⚠ = the fastest run was more than 1.5 times as fast as the slowest. - = not tested.
Client, API, Postgres and Redis shared one laptop (AMD Ryzen 7 7840HS w/ Radeon 780M Graphics, 16 threads, 7.4 GB for all of them). Compare the strategies with each other, not with other systems.
Source: [`bench-20261228T021257Z.json`](benchmark/results/bench-20261228T021257Z.json), commit `ea54096`.
<!-- benchmarks:end -->

**What the table shows**
- **Start with `atomic`.** It is one conditional `UPDATE` in Postgres. It never oversold here, and nothing was clearly faster in a burst.
- **`redis_lua` is not the fastest here.** On one container it is slower in a burst than `atomic` and `pessimistic`. One reason: every request still needs a lease in Postgres ([measured in ADR-0009](docs/decisions/0009-measuring.md)).
  On three containers these three are about equal.
- **In a steady stream of purchases** (the [journey test](docs/benchmarks.md#s2)), `redis_lua` completes fewer purchases, but a buyer waits less for a reservation.
- **`local_lock` is dangerous because it looks correct.** It passes the burst on one container and oversells on three.
- **On one container the API is the limit.** Its single Python process uses almost a whole core, while Postgres and Redis have time left. With `local_lock` it uses less, because requests wait for the lock.

## The problem

The obvious code reads the stock, checks it, and writes it back. This is what happens when two buyers do it at the same time:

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

A test with one buyer at a time never finds this. The counter looks right too, so the check here compares it with the reservations.

| Strategy | How it takes a unit | |
|---|---|---|
| `naive` | Read, check in Python, write | Oversells. It is here to show the bug |
| `local_lock` | The same, behind a lock inside the API process | Oversells on more than one container. Can lose returned units even on one |
| `pessimistic` | `SELECT … FOR UPDATE`: one buyer at a time | Correct |
| `atomic` | One `UPDATE … WHERE available >= n` | Correct, and the simplest |
| `optimistic` | Try, and start again if somebody was faster | Correct, but may ask buyers to try again |
| `redis_lua` | One Lua script in Redis; Postgres follows through a stream | Correct, but by far the most work to build |

## Architecture

Payments run against a mock gateway. No real payment provider is connected.

```mermaid
flowchart LR
    buyers([Buyers]) --> nginx --> api["API<br/>1 to 3 containers"]
    api --> pg[("PostgreSQL")]
    api --> redis[("Redis")]
    api <--> mock["Mock payment<br/>gateway"]
    workers["6 workers: start and end sales, admit buyers,<br/>expire holds, save the stream,<br/>publish events, repair"] --> pg
    workers --> redis
```

Python 3.12, FastAPI, PostgreSQL 16, Redis 7, nginx, Prometheus, Grafana, Docker Compose. More in [docs/architecture.md](docs/architecture.md), all decisions in [docs/decisions](docs/decisions/README.md), older measurements in [docs/experiments.md](docs/experiments.md).

## What can go wrong, and what happens then

| Problem | Answer |
|---|---|
| Two buyers want the last unit | The check, the limit per customer and the stock change happen in one step |
| A buyer reserves and leaves | The hold ends at a fixed time, and a worker puts the unit back. If the worker is late, the hold still counts as ended |
| A request is sent twice | Both requests carry the same idempotency key. The buyer gets the same answer and no second reservation |
| A payment is reported twice, late, or with a wrong amount | Every webhook is checked against the order. The order is paid only if the buyer gets the units. Otherwise the money is marked for refund |
| A payment is never reported | A worker, the reconciler, asks the gateway |
| Redis crashes | Redis writes each change to disk before it answers |
| Redis loses everything | The sale pauses. Its stock is rebuilt from what Postgres knows, and the sale goes on |
| An API container or a worker is killed | Every step is safe to repeat. nginx uses the other containers |
| Far more buyers than the API can serve | A waiting room lets them in at a fixed rate. Places are signed, so nobody can fake one |

`make chaos` causes these crashes during a sale and then checks every rule. The rules are in [docs/architecture.md](docs/architecture.md#what-must-always-be-true).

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
| `make bench-all && make report` | The whole measurement and the table above. Takes one to two hours; use the computer for nothing else |
| `make down` | Stop everything; the data stays |

A GitHub workflow takes the commands in the second block from this page and runs them on a clean Linux machine. **Not tested: macOS, and Windows without WSL.**

![The dashboard during a sale: stock, requests, response times, connections](docs/images/dashboard.png)

*A sale of 300 units on the dashboard. The numbers in the picture are an example, not a benchmark.*

## Decisions and what they cost

| Decision | Cost | |
|---|---|---|
| One interface for all strategies; the service owns the transaction | The interface has to fit Postgres and Redis | [ADR-0001](docs/decisions/0001-inventory-strategy-pattern.md) |
| With `redis_lua`, Redis owns the stock and Postgres follows | Two stores that must agree, one more worker, one more kind of repair | [ADR-0002](docs/decisions/0002-redis-owns-the-stock.md) |
| The idempotency key is saved in the same transaction where possible. Where not, a lease protects it | One more row per request, even for refused ones | [ADR-0003](docs/decisions/0003-idempotency.md) |
| A webhook is checked, never simply believed | More cases to handle than "paid" and "failed" | [ADR-0004](docs/decisions/0004-late-payments.md) |
| Holds end by the clock, not when a worker runs. A ledger explains every counter | One more row per change | [ADR-0005](docs/decisions/0005-hold-lifecycle-and-ledger.md) |
| A worker finds and repairs differences between Redis and Postgres. Rebuilt stock gets a new version number | One more check in every reserve of `redis_lua` | [ADR-0006](docs/decisions/0006-reconciliation-and-outbox.md) |
| Places in the queue are signed, so a crash cannot lose them | After a crash, a pause until everybody is back | [ADR-0007](docs/decisions/0007-waiting-room.md) |
| Two separate checks keep merchants apart. Three containers are optional | New code has to pass both checks | [ADR-0008](docs/decisions/0008-merchants-and-scaling.md) |
| The rules for a valid measurement were written before the results | Some runs have to be repeated | [ADR-0009](docs/decisions/0009-measuring.md) |

## Limits
- Payments only run against a mock gateway. No real payment provider is connected.
- Buyers are not verified. The API trusts `X-Customer-Id`, so one person can use many ids. A real shop would have to sign them.
- Everything runs on one computer. If Postgres is lost, so is the data. Preventing that needs a replica and backups.
- Refunds are not carried out. The system only sends an event that one is due.

## What I would change for 100 times the load
None of this is built or measured.
1. **Refuse without Postgres.** In a flash sale most buyers get nothing, but each refusal is still saved. With `redis_lua`, the script could check for repeated requests, and only winners would write to Postgres.
   I would first have to prove that this is safe when Redis loses its data ([ADR-0009](docs/decisions/0009-measuring.md)).
2. **Split the stock of one sale** into several parts, each with its own row or key. Then buyers do not all wait for the same one. The cost: the last units are harder to find.
3. **One stream and one persister per group of sales** instead of one for all.
4. **A replica for Postgres and for Redis,** and API containers on several machines behind a real load balancer.
5. **The waiting room at the edge,** so that waiting buyers never reach the API.
6. **Signed customer ids and a rate limit for buyers.** At this size, expect bots.

## Licence
[MIT](LICENSE)
