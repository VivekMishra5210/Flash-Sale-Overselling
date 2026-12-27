# Architecture

How the parts fit together, and which one decides what. The reasons are in the [decisions](decisions/); this page links to them. Measurements are in [benchmarks.md](benchmarks.md).

## The parts

```mermaid
flowchart LR
    buyers([Buyers]) --> nginx
    merchant([Merchant, API key]) --> nginx
    nginx["nginx<br/>(only with three containers)"] --> api["API, 1 to 3 containers<br/>FastAPI, one process each"]
    api --> pg[("PostgreSQL<br/>orders, payments, ledger,<br/>idempotency keys")]
    api --> redis[("Redis<br/>stock of redis_lua, stream,<br/>waiting rooms, rate limits")]
    api <--> mock["Mock payment gateway"]
    subgraph workers["Workers, one process each"]
        scheduler[sale_scheduler]
        admitter
        expiry[expiry_worker]
        persister[stream_persister]
        relay[outbox_relay]
        reconciler
    end
    workers --> pg
    workers --> redis
    reconciler -.->|asks about payments| mock
```

Prometheus collects metrics from port 9100 of the API and every worker, and Grafana shows them (`make observe`). That port is never published.

| Process | Job | If it stops |
|---|---|---|
| API | Answers buyers and merchants | nginx uses the other containers. Everything the API was doing is safe to repeat |
| `sale_scheduler` | Starts and ends sales; puts the stock of `redis_lua` into Redis | Sales start late |
| `admitter` | Lets waiting buyers in, at the rate of the sale | The queue stands still; places are kept |
| `expiry_worker` | Returns the units of holds that are over; deletes old idempotency keys | Units come back late. No answer becomes wrong: a hold ends by the clock, not by the worker |
| `stream_persister` | Brings the changes of `redis_lua` into Postgres, in order | Postgres shows an older moment; selling goes on |
| `outbox_relay` | Publishes events for other systems, at least once | Events wait in Postgres |
| `reconciler` | Compares the stores, repairs differences, asks the provider about unpaid orders | Differences stay. A sale that Redis has lost stays closed |

## Layers in the code
**Routes → services → strategies and database.** A route turns HTTP into one call of a service. A service owns the transaction and the business rules. A strategy only knows how to take and return units.

| Folder | Content |
|---|---|
| `app/api/` | Routes, API keys, request context |
| `app/services/` | Sales, holds, checkout, payments, idempotency, waiting room, outbox, repair |
| `app/strategies/` | Six ways to take a unit, one interface ([ADR-0001](decisions/0001-inventory-strategy-pattern.md)) |
| `app/lua/` | The scripts that Redis runs as one step |
| `app/db/` | Tables, sessions, the filter that separates merchants |
| `workers/` | The six processes above |
| `mock_payment/` | The payment gateway: a separate service that imports nothing from `app/` |
| `benchmark/` | Load, invariants, chaos, and the rules that say when a measurement counts |

## Who decides about the stock

| | Postgres strategies | `redis_lua` |
|---|---|---|
| Who takes the unit | A transaction in Postgres | One Lua script in Redis |
| Reservation, ledger, counters | In the same transaction | Afterwards, through a stream |
| Idempotency key | In the same transaction | A lease before and an answer after the call to Redis |
| Clock for deadlines | Postgres | Redis |
| If Redis loses its data | No stock is lost | The sale closes until it is rebuilt from Postgres |

`sales.stock_epoch` says which of the two owns a sale. Empty means Postgres. Every rebuild gives the sale a new epoch, so a request that took its unit from the old stock cannot save its answer any more
([ADR-0002](decisions/0002-redis-owns-the-stock.md), [ADR-0006](decisions/0006-reconciliation-and-outbox.md)).

### A reserve with a Postgres strategy

```mermaid
sequenceDiagram
    participant B as Buyer
    participant A as API
    participant P as PostgreSQL
    B->>A: POST reservation, Idempotency-Key
    A->>P: BEGIN, insert the key
    Note over A,P: Key already there: the stored answer is sent again
    A->>P: check the limit and take the unit, in one step
    A->>P: reservation, ledger, stored answer
    A->>P: COMMIT
    A-->>B: 201, or 409 SOLD_OUT
```

A crash before the commit undoes everything, including the key. So a retry is simply a new attempt.

### A reserve with `redis_lua`

```mermaid
sequenceDiagram
    participant B as Buyer
    participant A as API
    participant P as PostgreSQL
    participant R as Redis
    participant S as stream_persister
    B->>A: POST reservation, Idempotency-Key
    A->>P: save the key with a reservation id (lease, 30 s)
    A->>R: Lua: limit, stock, hold and event in one step
    A->>P: is the epoch still right? save the 201
    A-->>B: 201, or 409 SOLD_OUT
    S->>R: read events
    S->>P: ledger and counters, then acknowledge
```

If the API dies after the call to Redis, a retry finds the same reservation id and gets the same unit, not a second one. The saved `201` later proves the promise if Redis loses its data. That is why the lease stays in
Postgres although it costs time ([ADR-0009](decisions/0009-measuring.md)).

## States

```mermaid
stateDiagram-v2
    direction LR
    state "Hold" as hold {
        [*] --> HELD
        HELD --> CONFIRMED: paid
        HELD --> RELEASED: given back by the buyer
        HELD --> EXPIRED: deadline
    }
    state "Sale" as sale {
        [*] --> SCHEDULED
        SCHEDULED --> WARMING
        WARMING --> LIVE
        LIVE --> SOLD_OUT: no unit left
        SOLD_OUT --> LIVE: a unit came back
        LIVE --> ENDED
        SOLD_OUT --> ENDED
    }
```

An order goes from `PENDING_PAYMENT` to `PAID`, or to `FAILED` when its hold is over. If money still arrives after that, the units are taken again if there are any (`PAID`), otherwise the order becomes `REFUND_REQUIRED`
([ADR-0004](decisions/0004-late-payments.md)).

## What must always be true

| | Rule |
|---|---|
| I1 | Never more units sold than exist |
| I2 | Available + held + sold = total |
| I3 | No counter below zero |
| I4 | At most one order per reservation and one accepted payment per order |
| I5 | Adding up the ledger gives exactly the counters |
| I6 | No customer has more units than allowed |
| I7 | The same idempotency key gets the same answer and has no second effect |

`app/services/invariants.py` checks them from the rows in Postgres, not from the counters alone, because a lost update leaves counters that still add up. The same check runs at the end of the concurrency tests, every
benchmark run and every chaos run. `naive` and `local_lock` are expected to fail it; that is what they are for.

## Order of locks
Persister lock → idempotency key or webhook event → order → reservation → inventory → sale. Every transaction takes them in this order, so two of them cannot wait for each other in a circle.

## Merchants
Every query filters by merchant. The session filters a second time and refuses to read merchants' tables until it knows for whom it works. A new route fails a test until somebody has said who may use it
([ADR-0008](decisions/0008-merchants-and-scaling.md)).

## Known limits
- Buyers are not verified: `X-Customer-Id` is believed. One person can use many ids and so get around the limit per customer. Buyer endpoints have no rate limit.
- Losing Postgres is not covered. That needs backups and a replica.
- One `stream_persister` works at a time, because the order of events matters. If it is too slow, Postgres falls behind while selling goes on.
- Everything runs on one computer with Docker Compose. There is no second Redis and no second Postgres.
- Refunds are announced, not carried out.
- Payments run against a mock gateway. No real payment provider is connected.
