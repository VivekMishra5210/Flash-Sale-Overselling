# Architecture

How the parts fit together, and which one decides what. The reasons are in the [decisions](decisions/); this page links to them. Measurements are in [benchmarks.md](benchmarks.md), older ones in [experiments.md](experiments.md).

## What it is for, and what it is not
Merchants sell a small number of units to many buyers at the same moment. One sale has one product, and a buyer reserves a few units at most.

Left out on purpose: accounts for buyers, a shop front, shipping, taxes, discounts, carts with several products, real money, carrying out refunds, Kubernetes. Not built, but possible next: webhooks to merchants, a waiting list for returned units, a public demo.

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

## The API
Errors are `application/problem+json` ([RFC 9457](https://www.rfc-editor.org/rfc/rfc9457)) with a stable `code`. The running API describes itself at `/docs`.

| Who | Header | Endpoints |
|---|---|---|
| Merchant | `X-API-Key` | `POST /v1/products` · `GET /v1/products/{id}` · `POST /v1/sales` · `GET /v1/sales/{id}` · `GET /v1/sales/{id}/stats` |
| Buyer | `X-Customer-Id` | `POST /v1/sales/{id}/queue` · `GET /v1/sales/{id}/queue/{ticket}` · `POST /v1/sales/{id}/reservations` · `DELETE /v1/reservations/{id}` · `POST /v1/reservations/{id}/checkout` · `GET /v1/orders/{id}` |
| Payment provider | A signature over the raw body | `POST /v1/webhooks/payments/{provider}` |
| Operator | `X-Admin-Token` | `GET /admin/sales/{id}/invariants` · `POST /admin/sales/{id}/reset` · `POST /admin/reconcile` |
| Anybody | | `GET /healthz` · `GET /readyz` |

- Reserve and checkout need an `Idempotency-Key`. With a waiting room, reserve also needs the `X-Admission-Token` from the poll.
- The merchant of a buyer's request is the one of the sale, reservation or order in the URL.
- The admin endpoints exist only if `ADMIN_TOKEN` is set.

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

### Life of a sale
- A sale must start at least 10 s after it is created (`422 SALE_STARTS_TOO_SOON`).
- 60 s before the start its stock is prepared (`WARMING`); for `redis_lua` this puts it into Redis. A sale that starts sooner is prepared when it is created.
- The reserve that takes the last unit sets `SOLD_OUT` in the same step. A returned unit sets it back to `LIVE`.
- At `ends_at` the sale is `ENDED` for good. No hold lasts longer than its sale.

### Orders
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

## Rules for changing the code
These are easy to break by accident.

- **Money** is whole paise, never a float. **Time** is UTC. A deadline is compared with the clock of the store that decides, never with that of a container.
- **Whatever ends or takes a hold in Postgres** first checks that Postgres owns the stock (`stock_epoch` is empty). Whatever saves a result of `redis_lua` calls `require_open()` in the same transaction.
- **"Redis does not know this hold" never means "the hold has ended".** Anything unclear is `503`, never "sold out".
- **A final "no" that is to be repeated is a `Rejection`.** Any other `AppError` rolls back and is not stored.
- **The payment provider is never called while a transaction is open.**
- **The ledger is only added to.** A repair that cannot name the real event writes one `ADJUSTED` row.
- **A state change and its event** are written in one transaction.
- **A new route** goes into `tests/routes.py`. **A new use of `all_merchants`** goes into the list in `test_merchant_separation.py`.
- **A new label of a metric** goes into `LABELS` in `tests/integration/test_metrics.py`, and must not grow with use.
- **nginx** never gets `non_idempotent`, and no answer to a poll may say "ask again" in more than `LONGEST_POLL_S`.
- **Tests use real Postgres and Redis**, with databases of their own. Only the payment provider is replaced. A test about concurrency holds a lock to force the overlap: many requests at once can pass on broken code.

Good to know:
- After `make seed` alone, a sale of `redis_lua` has no stock in Redis and answers `503`. `make burst` resets it.
- All containers must run the same strategy; `make burst STRATEGY=…` restarts the workers too.
- After a change of `infra/nginx/nginx.conf`, a running nginx container must be made again.
- `outbox`, `processed_webhooks` and `drift_reports` are never cleaned up. An event that cannot be applied stops `stream_persister` until a person acts.

## Metrics and alerts
Every process serves its metrics on port 9100, inside the Compose network only. Numbers about the whole system come from the reconciler alone, or three containers would report them three times. No label grows with use: no customer, order or
request ids and no raw URLs. The one exception is `sale_id` on the stock gauges, for a limited number of recent sales.

The alerts are shown, not sent: units oversold, a difference that was not repaired, the connection pool almost full, a container down or no API at all, a worker stuck, a growing stream, orders that need a person, new refunds.

## Faults on purpose
`make chaos` breaks something during a sale and then compares every answer a buyer got with the database. The stock is 60 units for 150 buyers. Results: [39 runs](experiments.md#chaos-39-runs), [66 runs](experiments.md#chaos-66-runs).

| | Fault |
|---|---|
| C1 | Redis is killed for 5 s |
| C1b | Redis is killed and its data deleted |
| C1q | The same while buyers wait in a queue |
| C2 | `stream_persister` is killed for 10 s |
| C3 | An API container is killed for 10 s |
| C3k, C3s, C3f | Behind nginx, an API container is killed, stopped, or frozen for 45 s |
| C4 | The payment gateway fails, repeats webhooks and sends some after the hold has ended |
| C5 | `expiry_worker` is killed while holds end |
| C6 | The payment gateway never sends some webhooks |
| C7 | `outbox_relay` is killed while it publishes |
| C8 | The `admitter` is killed while buyers wait |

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
