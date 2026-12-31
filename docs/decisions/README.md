# Decisions

The large decisions each have a page (an ADR): the situation, the decision, what was rejected, and what it costs. The smaller ones are in the list below.

| | |
|---|---|
| [ADR-0001](0001-inventory-strategy-pattern.md) | All strategies behind one interface; the service owns the transaction |
| [ADR-0002](0002-redis-owns-the-stock.md) | `redis_lua`: Redis owns the stock, Postgres follows |
| [ADR-0003](0003-idempotency.md) | Idempotency: one transaction where possible, a lease where not |
| [ADR-0004](0004-late-payments.md) | Payments: a webhook is a claim, and money is never lost |
| [ADR-0005](0005-hold-lifecycle-and-ledger.md) | How holds end, the order of locks, the ledger |
| [ADR-0006](0006-reconciliation-and-outbox.md) | Finding and repairing differences between the stores; publishing events |
| [ADR-0007](0007-waiting-room.md) | The waiting room |
| [ADR-0008](0008-merchants-and-scaling.md) | Merchants kept apart twice; three containers behind nginx |
| [ADR-0009](0009-measuring.md) | How the strategies are measured |

**Phases.** The project was built in steps, and some pages name them:
0 foundation · 1 `naive` and the proof of the bug · 2 the correct Postgres strategies · 3 holds and ledger · 4 idempotency · 5 orders and payments · 6 `redis_lua` · 7 repair, outbox, chaos · 8 merchants, waiting room, three containers · 9 metrics,
benchmarks, documentation.

## The list
Code and ADRs refer to these ids. **Missing numbers were dropped:** they were only about how the work was organised, or about an idea that was given up.

### Stock and strategies
| Id | Decision | More |
|---|---|---|
| D3 | With `redis_lua`, Redis owns the holds during a sale. Checkout copies a reservation into Postgres when it needs it | [0002](0002-redis-owns-the-stock.md) |
| D6 | A sale says itself whether it has a waiting room (off by default) and how many buyers per second are let in | [0007](0007-waiting-room.md) |
| D7 | The step that takes the last unit also marks the sale `SOLD_OUT`; a returned unit sets it back to `LIVE`. A sale must start at least 10 s from now; if it starts in less than 60 s, its stock is prepared at once | [Life of a sale](../architecture.md#life-of-a-sale) |
| D11 | One Uvicorn worker per container. `local_lock` depends on it, and more capacity comes from more containers | [0008](0008-merchants-and-scaling.md) |
| D15 | With `redis_lua`, "sold out" is known in Redis first. `sales.status` in Postgres follows and may be behind for a moment | [0002](0002-redis-owns-the-stock.md) |
| D19 | The service owns the transaction and passes its session to the strategy. `local_lock` gets a hook, so that it keeps its lock until after the commit | [0001](0001-inventory-strategy-pattern.md) |
| D21 | `naive` checks the limit per customer too, with the same race | [0001](0001-inventory-strategy-pattern.md) |
| D42 | `appendfsync always` until lost data can be rebuilt. Closed by D52 | [0002](0002-redis-owns-the-stock.md) |
| D43 | For `redis_lua` only, counters and ledger in Postgres follow through the stream, not in the transaction of the webhook | [0002](0002-redis-owns-the-stock.md) |
| D45 | `sales.stock_epoch` says who owns the stock of a sale. It is part of every Redis key and event | [0002](0002-redis-owns-the-stock.md) |
| D46 | Stock is not put into Redis for a sale that has an idempotency key in progress or with a stored `201`: units may be gone already | [0002](0002-redis-owns-the-stock.md) |
| D49 | Redis does not store the order id with a sold hold. A reservation has only one order, so "already sold" is enough | [0002](0002-redis-owns-the-stock.md) |
| D52 | `appendfsync always` for good. `everysec` stays available as a setting | [0002](0002-redis-owns-the-stock.md) |

### Holds and ledger
| Id | Decision | More |
|---|---|---|
| D5 | `inventory`, `payments` and `inventory_ledger` carry the merchant's id too | [0008](0008-merchants-and-scaling.md) |
| D23 | A hold ends by the clock. Correctness never depends on when a worker runs; the worker only returns stock | [0005](0005-hold-lifecycle-and-ledger.md) |
| D24 | A hold never lasts longer than its sale | [0005](0005-hold-lifecycle-and-ledger.md) |
| D26 | Workers look for work about once a second, and several copies of each may run | [0005](0005-hold-lifecycle-and-ledger.md) |
| D27 | Every sale has an opening entry in the ledger. Only the admin reset deletes ledger rows | [0005](0005-hold-lifecycle-and-ledger.md) |

### Idempotency
| Id | Decision | More |
|---|---|---|
| D1 | A key belongs to one merchant and one customer | [0003](0003-idempotency.md) |
| D2 | With Postgres strategies, the key is saved in the transaction of the reservation. `redis_lua` and every checkout use a lease of about 30 s, which another request may take over once it has run out | [0003](0003-idempotency.md) |
| D16 | The answer is saved together with the change. Final answers, also "sold out", are repeated; answers that may change are not saved. A repeated checkout uses the existing order | [0003](0003-idempotency.md) |
| D28 | "The sale is not open" is not saved: a retry may succeed | [0003](0003-idempotency.md) |
| D29 | `expiry_worker` deletes keys older than 24 h, about once a minute, in small batches | [0003](0003-idempotency.md) |
| D30 | A key also stores its sale, for the admin reset and for the check of I7 | [0003](0003-idempotency.md) |
| D31 | If the sale is already sold out, a new key is stored with that answer in one `INSERT`. This was kept because it measurably reduced the cost | [0003](0003-idempotency.md), [measured](../experiments.md#what-idempotency-costs) |
| D32 | The end time of a lease is also the proof of who owns it. The last transaction locks and checks the key before it changes anything | [0003](0003-idempotency.md) |
| D33 | Old keys are deleted in a loop of their own, 500 per transaction | [0003](0003-idempotency.md) |
| D44 | The lease of `redis_lua` stays in Postgres. Confirmed by D50 | [0002](0002-redis-owns-the-stock.md) |
| D48 | With `redis_lua`, a sale that is not open stores no key at all | [0003](0003-idempotency.md) |
| D50 | The lease stays in Postgres although `redis_lua` would be up to 1.59 times as fast without it in a burst on three containers. The stored `201` proves a reservation that Redis may have lost | [0009](0009-measuring.md) |

### Payments
| Id | Decision | More |
|---|---|---|
| D4 | Refunds are not carried out. An order in `REFUND_REQUIRED` takes no stock and has no ledger entry | [0004](0004-late-payments.md) |
| D8 | A late payment may take the units again only within the limit per customer. If the sale is over, it is marked for refund | [0004](0004-late-payments.md) |
| D34 | A failed attempt to pay changes neither the order nor the hold. The buyer may try again until the hold ends | [0004](0004-late-payments.md) |
| D35 | The provider's order id is stored with the order, and `payments` has one row per attempt. The database allows one accepted payment per order | [0004](0004-late-payments.md) |
| D37 | A late payment gets a new reservation. If other buyers are in the way at that moment, the answer is `503` and the provider sends the event again; that is never a reason for a refund | [0004](0004-late-payments.md) |
| D38 | `REFUND_REQUIRED` is final. Later payments of that order are marked for refund too | [0004](0004-late-payments.md) |
| D39 | A webhook for an unknown order gets `404` and an error in the log. A payment without any order is ignored with a `2xx` | [0004](0004-late-payments.md) |
| D40 | Payment settings are checked where the provider is created, so workers need no payment secrets. Changed by D54 for the reconciler | [0004](0004-late-payments.md) |
| D47 | An unpaid order is closed once its hold has ended, not when its deadline passes | [0004](0004-late-payments.md) |
| D51 | Payments use a mock gateway; a real provider is out of scope | [0004](0004-late-payments.md) |

### Repair
| Id | Decision | More |
|---|---|---|
| D53 | Only the reconciler may rebuild stock in Redis: sale paused, new epoch, every promise subtracted. It works by itself, but never on an oversold sale and never under `naive` or `local_lock` | [0006](0006-reconciliation-and-outbox.md) |
| D54 | The reconciler asks the provider about payments, so it knows its address. Secrets come only from `.env` and never reach a log | [0006](0006-reconciliation-and-outbox.md) |
| D55 | Differences are recorded in `drift_reports`, the log, the admin answer and a metric | [0006](0006-reconciliation-and-outbox.md) |
| D56 | A rebuild asks the provider about the sale's open orders. A paid hold that is overdue counts as sold only while units are left; otherwise its payment is a late one | [0006](0006-reconciliation-and-outbox.md) |
| D57 | A rebuild deletes every older stock of the sale in Redis, because an earlier rebuild may have died half-way | [0006](0006-reconciliation-and-outbox.md) |
| D58 | After 48 h an unpaid order is marked for a person (`review_reason`). It is still paid normally if the money arrives after all | [0006](0006-reconciliation-and-outbox.md) |
| D59 | Logged errors contain no local variables: these had included payment secrets | [0006](0006-reconciliation-and-outbox.md) |
| D60 | A sale is checked until 24 h after its end | [0006](0006-reconciliation-and-outbox.md) |

### Merchants, waiting room, containers
| Id | Decision | More |
|---|---|---|
| D25 | A sale with a waiting room is refused (`422 WAITING_ROOM_UNAVAILABLE`) while waiting rooms are switched off | [0007](0007-waiting-room.md) |
| D61 | Merchants are kept apart by a filter in the session and by tests, not by row-level security in Postgres | [0008](0008-merchants-and-scaling.md) |
| D62 | Only the merchant API has a rate limit. Without Redis it lets requests through | [0008](0008-merchants-and-scaling.md) |
| D63 | `X-Customer-Id` is not verified and buyer endpoints have no rate limit. These are known limits | [0007](0007-waiting-room.md) |
| D64 | The API signs the admission token, not the admitter. Tickets carry their place | [0007](0007-waiting-room.md) |
| D65 | PyJWT and the image `nginx:1.30-alpine`. `ADMISSION_SECRET` has no default | [0007](0007-waiting-room.md) |
| D66 | Waiting buyers hear "sold out" from the poll. A reserve still looks up its key first | [0007](0007-waiting-room.md) |
| D67 | Three containers are an extra (`make scale`), not the default | [0008](0008-merchants-and-scaling.md) |
| D68 | nginx sends a request to the container with the fewest open ones, so a frozen container gets few | [0008](0008-merchants-and-scaling.md) |
| D69 | Postgres ends a transaction of the API that pauses for 5 s, because a frozen container must not keep row locks | [0008](0008-merchants-and-scaling.md) |
| D70 | An expired token may finish a crashed `redis_lua` request only if Redis knows its reservation | [0007](0007-waiting-room.md) |
| D71 | After a lost queue nobody is admitted for 35 s: 30 s for the polls, 5 s for a clock that is corrected | [0007](0007-waiting-room.md) |

### Running and measuring
| Id | Decision | More |
|---|---|---|
| D14 | Four benchmark scenarios. All strategies run in S1. S2 has only `atomic`, `pessimistic` and `redis_lua`, S3 has `local_lock` and the correct ones, S4 only the correct ones | [0009](0009-measuring.md) |
| D17 | SQLAlchemy 2.1, used in the style of 2.0 | |
| D18 | Successful health checks are logged as `DEBUG`, failed ones as `WARNING` | |
| D22 | Health checks have a Postgres connection of their own, so a full pool does not look like a dead database | [0008](0008-merchants-and-scaling.md) |
