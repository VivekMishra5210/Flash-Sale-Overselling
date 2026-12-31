# Phase 8 — Merchants, rate limits, waiting room, three containers

Status: **complete: merged into `main` (PR #9), CI green (confirmed 2026-12-26).** The report starts at "Report" below; before it is the approved plan. Branch `phase-8-scale-waiting-room`.
Source: `docs/plan.md` §8.6, §8.7, §9, §11 Phase 8, §12.2; decisions D6, D11, D25, D50. External facts were read in the official docs on 2026-12-25 and
are linked where used. "Tried" means a throwaway experiment on this laptop, not project code.

Goal: many merchants, many buyers and several API containers, without weakening one promise from Phases 1 to 7.

## The owner's eight rules, checked against this plan (2026-12-25)
| Rule | Gap found | Fix |
|---|---|---|
| 1 Token order | "Without Postgres" was not quite true: whether a sale has a waiting room is stored in Postgres | Each container reads it once per sale and remembers it, because it never changes |
| 2 Keyed shuffle | HMAC was planned, but the ticket showed the score in clear text, and the poll showed the position before the start | A ticket from before the start says only "early"; the API calculates the score again. No position before the start |
| 3 Wait after a wipe | **5 s was too short for this rule** | No answer ever says more than 30 s, and the admitter waits 35 s. The longest pause was 60 s ± 20% before, so far more polls per second (measured, rule 6) |
| 4 Second filter | It was on only for the merchant API, and a session without a merchant was simply not filtered | Every session refuses to touch merchants' tables until it has a merchant or says "all merchants". Buyers and webhooks get the merchant of the sale. Raw SQL, `__table__` and bulk updates are refused |
| 5 Secret | A default in Compose was planned | No default anywhere. `WAITING_ROOMS=on` without `ADMISSION_SECRET`: the API does not start. Off (the default): sales with a waiting room are refused |
| 6 Measure polling | M4 existed, but could be read as a calculation | 10,000 real tickets, polls counted by the server |
| 7 Frozen container | `docker pause` was an extra | Part of C3; the waiting times are reported |
| 8 Known limits | Hidden in two answers | A section of its own, also in the ADR and in `docs/plan.md` |

Where the text below differs from this table, the table counts.

## Known limits, stated openly
- **Buyer endpoints have no rate limit.** A client that sends thousands of reserves is served like everybody else. Only polls are limited, per ticket.
- **Customer ids are not verified.** `X-Customer-Id` is a claim. One person can use many ids, and so hold many places in the queue and buy more than `per_customer_limit`. Anybody can use another person's id.

## The idea in five rules
1. **The merchant comes from the API key, never from the request body or URL.** A second net filters a query that forgot it.
2. **The waiting room is about load and fairness, never about correctness.** If it fails completely, the strategies still prevent overselling.
3. **A ticket carries its own place, signed.** Redis can lose the queue, and the buyers bring it back.
4. **An old answer beats every new check.** Admission is checked only for a request we have never seen.
5. **nginx repeats only what cannot have happened yet.** Everything else is repeated by the buyer, who has the idempotency key.

## What I found while reading and trying
- **Buyer requests name no merchant.** The merchant is inferred from the sale, as `docs/plan.md` §9 says. Question 1 says what follows from that.
- **`burst.py` can send only about 520 requests/s** (517–524 in three runs, 2,000 requests, against an nginx that returns a constant `409`). Phase 6 reached at most 260/s with the API
  process 82–98% busy, so its conclusions stand. Three containers could go past the client. It needs several processes first (question 10).
- **The "sold-out fast path without Postgres"** in `docs/plan.md` §8.6 contradicts D16: a buyer whose `201` got lost must still get it after the sale has sold out, and that answer is in
  Postgres. See decision 6.
- **uvicorn closes idle connections after 5 s, nginx keeps them for 60 s.** nginx could send a `POST` into a connection that is just closing, and may not repeat it. Must be fixed for three
  containers (question 9).

## Your ten questions

### 1. Merchant separation
| Who | How the merchant is known | How a query is limited |
|---|---|---|
| Merchant API | `X-API-Key` → `tenant_id` | Every service takes `tenant_id` as a required argument and filters by it (as today) |
| Buyer API | From the sale, reservation or order in the URL | By that id **and** `X-Customer-Id`; everything saved gets the sale's `tenant_id` |
| Webhook | From our order | Signature, then our provider order id |
| Workers, `/admin` | All merchants, on purpose | `/admin` is for us, not for merchants |

**What A sees when asking for B's data:** `404`, with the same body as for an id that never existed. Not `403`, which would confirm that it exists. A sale for B's product: `404 PRODUCT_NOT_FOUND`.

**What catches a forgotten filter.** Three nets:
1. **The session filters too.** After the API key is checked, the session knows its merchant and adds `tenant_id = …` to every query on a merchant's table
   ([`with_loader_criteria`](https://docs.sqlalchemy.org/en/21/orm/queryguide/api.html#sqlalchemy.orm.with_loader_criteria), which SQLAlchemy made for this). Tried with the shapes we use:
   select, count, `EXISTS`, join, subquery, update and delete all got the filter. **Raw SQL and `__table__` queries did not**, so the merchant session refuses those.
2. **A test over all routes.** It takes the route list from the app itself, and calls every merchant route as A with B's ids. A new route that is not on the list fails the test. It runs twice, with
   net 1 on and **off**, so net 1 cannot hide a missing filter.
3. **A test over all tables:** each has a `tenant_id` or is on a short list of exceptions.

**Rejected: Postgres row-level security.** It is stronger, because it also covers raw SQL. But our database user is a superuser, who
[always bypasses it](https://www.postgresql.org/docs/16/ddl-rowsecurity.html). We would need a second role and a setting in every transaction, for five merchant routes. Worth it once merchants
get more of the API.

**What stays open:** if customer `42` exists at A and at B, B's customer `42` could read A's order *if they knew its random UUID*. The header is unverified, so anybody who knows the UUID can do that already.

### 2. Rate limits
| Endpoint | Merchant limit | Why |
|---|---|---|
| Merchant API (products, sales, stats) | **Yes**, `tenants.rate_limit_per_sec` | Their own programs call it |
| Reserve, checkout, release, orders | **No** | Many buyers are the merchant's success, not misuse |
| Queue | No; each ticket has its own limit (question 7) | |
| Webhooks | No | Refusing one means money we do not hear about |
| `/healthz`, `/readyz`, `/admin` | No | |

So a merchant's own flash sale can never use up their limit. What protects us from a sale's buyers is the waiting room. **The price:** a sale *without* one can slow down other merchants, because they
share containers and Postgres. This phase does not solve that.

**How:** a token bucket in one Lua script with Redis's clock. It refills at the limit per second and holds one second's worth. Too fast: `429 RATE_LIMITED` with `Retry-After`. The key is checked first, so nobody can use
up another merchant's limit.

**Redis down: the request is let through**, with a warning in the log. The limit protects us from too much traffic; refusing everybody would be the bigger failure. The check gets 100 ms, not the usual 2 s,
and after a failure it is skipped for one second, so a dead Redis does not slow every call.

**Not covered:** a flood of wrong API keys. Each costs one Postgres lookup. That needs a limit per address, in front of the application.

### 3. Fairness of the queue
**Places.** One sorted set per sale, one entry per customer id.
- **Before the start:** the score comes from HMAC(secret, sale, customer). It looks random and nobody can predict it, but it is **always the same for the same customer**. Joining again gives the same place, and joining early gives no advantage.
- **After the start:** the arrival time by Redis's clock, behind everybody who came before the start. Joining again keeps the first one.

| Attempt | Result |
|---|---|
| Join again for a better random place | Same place |
| Two tabs, two devices, same customer id | One entry, same ticket |
| Change the ticket | Signature wrong: `404` |
| Use someone else's ticket or token with one's own id | Refused, the customer id is part of the signature |
| Let the admission expire, then join again | New place at the end |

**What we cannot prevent**, because `X-Customer-Id` is only a claim:
- One person with 1,000 made-up ids gets 1,000 places. This also defeats `per_customer_limit`, already today.
- Somebody can use another person's id and take their place or their limit.

Both need a verified customer, for example an id signed by the merchant's shop. That is not in the plan. What we can do is limit the damage: at most 100,000 waiting per sale
(`503 QUEUE_FULL`), so that a flood of tickets does not fill the Redis that holds the stock. Tried: 100,000 entries took 8.8 MB.

### 4. Redis is wiped while people are queuing
**They keep their places.** The ticket is `score + signature`; its next poll finds no entry and puts it back with the score it carries.

- **Before the start,** joining again works as well: same customer, same score.
- **After the start,** the arrival time is only in the ticket. Whoever lost the ticket too joins at the end.
- **Order while they come back:** the admitter waits 5 s after it finds the queue gone. That is enough because of the poll rule in question 7: whoever is near the front polls every 2 s, and everybody else polls again
  before their turn.
- **Already admitted:** the token works without Redis. If somebody was admitted but had not seen the token yet, they queue again at their old place.
- **A side effect we accept:** someone whose admission had expired can use the old ticket once more, because the note about it is gone.

If Redis only restarts, nothing is lost (`appendfsync always`). While it is down: queue endpoints answer `503` with `Retry-After`. The stock itself follows ADR-0006; the queue has its own keys, so a rebuild of the stock
does not touch it.

### 5. Admission
**One script does a whole round:** it calculates how many are due since the last round, moves them from the queue to the admitted list and notes the time. By Redis's clock, all or nothing.

- **Two admitters:** the second finds that nobody is due yet. The rate stays the same.
- **Crash:** either the round happened or it did not. No token can get lost, because the admitter creates none: **the API signs the token when the buyer polls** (a change to `docs/plan.md` §8.6). A lost response is just polled again.
- **While no admitter runs,** nobody is admitted and all keep their places. Afterwards it continues at the normal rate; at most one second is made up for, so there is no wave.

| State of the stock | Admission | The poll says |
|---|---|---|
| Units available | `admit_rate_per_sec`, but per round never more people than there are units | `WAITING`, position |
| 0 available, some held | **Pauses**; the queue stays | `WAITING`, "all units are taken, some may come back" |
| A unit comes back | **Continues**, with as many people as units | as before |
| 0 available, 0 held | Stops: everything is paid | `SOLD_OUT`, stop polling |
| Sale ended | Stops | `ENDED`, stop polling |
| Stock paused or lost | Pauses until the reconciler is done | `WAITING` |

The admitter asks the strategy for these numbers: from Redis for `redis_lua`, from Postgres otherwise. It decides anew every second, so "sold out" is never final for it.

### 6. The admission token has expired, the retry has not
**The answer that already exists comes first.** What happens on a reserve with a waiting room:

| Token | Key already known | Key new |
|---|---|---|
| Valid | Original answer | Normal reserve |
| **Genuine but expired** | **Original answer** | `403 ADMISSION_REQUIRED`, nothing saved |
| Missing or forged | `403` at once, without touching Postgres | `403` at once |

- **The first request still running?** Looking the key up beforehand is not enough: the first request may not have committed yet, and the buyer would get a `403` although their reservation is about to exist. So the check sits
  **after** claiming the key, inside the same transaction. A retry waits there for the first request, as today (ADR-0003). Only if the key is really new is the expired token refused, and the key rolled back.
- **`redis_lua`, first request crashed half-way:** the key exists with its reservation id. The retry may take over and finish, although its token has expired: the first request had already been admitted.
- **Clock:** the token's end is compared with Postgres's `now()`, not with a container's clock.
- Checkout, release and orders never need a token.

A token is valid for 3 minutes from the admission, for one sale and one customer. A `403` is never stored.

### 7. Polling without overload
**The answer says when to come back,** and the wait depends on the place: half of the expected waiting time, at least 2 s, at most 60 s, ±20% at random. Before the start, the time until the start is added to it.
Somebody with 40 s to go polls after 20 s, then 10, 5, 2. So there is no wave at the start, and nobody learns more than 2.4 s late that it is their turn unless the queue moves faster than expected.

| Waiting (50 admitted per second) | Polls per second, calculated | If all polled every 2 s |
|---|---|---|
| 10,000 | about 510 | 5,000 |
| 50,000 | about 1,170 | 25,000 |
| 100,000 | about 2,010 | 50,000 |

**What a poll costs:** one signature and one read in Redis. **No Postgres**, no pool connection, no write. Tried with a dummy: one Python process answered 2,050–2,070 per second with 100 connections and 1,180 with 400,
while doing nothing else. So 10,000 waiting buyers are fine and 100,000 need all three containers. The settings of a sale that the queue needs are cached for 5 s per container.

**Clients that ignore the advice:** nginx allows one poll per second and *ticket* ([`limit_req`](https://nginx.org/en/docs/http/ngx_http_limit_req_module.html), the ticket is in the URL) and answers `429` before Python sees it. Not per address: a mobile network puts thousands of
buyers behind one address. A program that invents tickets costs us one signature each.

Rejected: long polling or a push channel. One open connection per waiting buyer is a different problem, not a smaller one.

### 8. Postgres connections
| | Connections |
|---|---|
| 3 API containers × (20 pool + 1 health) | 63 |
| expiry, scheduler, persister, outbox, admitter: 1 each | 5 |
| reconciler | 2 |
| **Total, at most** | **70** |

Your server allows 100, of which 3 are reserved for administrators (read from it): **97 usable, 27 to spare.** The pools have no overflow, so 70 is a hard maximum. A fourth API container during an update makes 91 and still fits; a
fifth does not. Polling needs none.

The benchmark records the highest number seen in `pg_stat_activity` and compares it with this table. **Do not run `make test` while three containers are under load:** the tests use the same server with pools of their own.

### 9. nginx
**When it may repeat a request on another container:**

| Situation | Repeat? |
|---|---|
| No connection to the container | Yes, any request: it cannot have arrived |
| `GET`, `DELETE`, connection broke or timed out | Yes, once. Our `DELETE` is safe to repeat |
| `POST` that was already sent | **No.** The buyer gets `502` or `504` and repeats it with the same key |
| Our own `503`, `429`, `500` | No. Another container would say the same |

That is nginx's [default](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_next_upstream); we never set `non_idempotent`. Reserve and checkout could take it, but creating a product or sale has no key, and a repeat could create a second sale.

**A failing container:** open-source nginx notices only through real requests; [active checks](https://nginx.org/en/docs/http/ngx_http_upstream_hc_module.html) are in the paid version. It connects within 1 s or tries the next one; after 3 failures in 5 s a container gets no
requests for 5 s. **A frozen container is the bad case:** it accepts connections but never answers, so those requests wait up to 35 s. That is longer than our own 30 s limit for a pool connection, so mere overload gets *our* answer and
does not look like a dead container.

**Finding containers:** by one shared name in Docker's DNS, asked again every 2 s (`resolve`, [free since 1.27.3](https://nginx.org/en/docs/http/ngx_http_upstream_module.html#server)). A restarted container with a new address is found, and the same configuration works for one or three.

**A container shutting down:** uvicorn's [lame-duck time](https://github.com/encode/uvicorn/blob/master/docs/server-behavior.md) (in our version 0.58). For 3 s it still accepts requests but closes each connection after its answer. Then it stops accepting,
finishes what is running (5 s) and exits, within Docker's 10 s. nginx's next attempts find no connection and go elsewhere, `POST` included.

**In normal operation:** uvicorn keeps idle connections for 75 s, longer than nginx's 60 s, so it is always nginx that closes them.

### 10. Measurements
| # | What | How |
|---|---|---|
| M1 | **`local_lock`, 3 containers, no delay** | First. 10 bursts of 2,000 buyers for 100 units; every result is reported, also "did not oversell". Only if none oversells: again with an artificial delay, in a separate, clearly labelled table |
| M2 | **`atomic` and `redis_lua`, 1 and 3 containers** | All behind nginx, 100 and 2,000 units, 3 runs each in rotating order, median. Same pool per container (20). Also one series without nginx, to see what nginx costs |
| M3 | **C3 behind nginx** | `docker kill`, 3 runs per strategy: longest gap, number of `502`, time until nginx stops trying. Also `docker stop` (expected: no error at all) and `docker pause` (frozen) |
| M4 | **Waiting room** | 10,000 waiting buyers who follow the advice: polls per second, response times, admitted per second, Postgres queries caused by polls (must be 0) |

**How I tell whether the load generator is the limit.** A run counts only if all of this is true, otherwise it is reported as "limited by the client":
1. **Ceiling first:** the same generator against an nginx with a constant answer. A run may use at most half of that rate. Today's ceiling is about 520/s, so `burst.py` first gets several processes.
2. **More client processes change nothing:** with twice as many, the result stays within the spread of the runs.
3. **No client process uses more than 80% of a core.**

Then I look for the real limit: CPU of each API container, Postgres, Redis and nginx, and waiting for the pool. Client and servers share one laptop with 16 threads. **If the whole machine is busy, the limit is the laptop,** and the report says so instead of claiming
that three containers do not help.

## Decisions for you
1. **Separation by the session filter and tests,** not by row-level security (question 1).
2. **Only the merchant API counts for the limit, and without Redis it lets requests through** (question 2).
3. **`X-Customer-Id` stays unverified.** The plan and the README then say openly that one person can hold many places.
4. **The API signs the token, not the admitter, and tickets carry their place** (questions 3–5). Changes `docs/plan.md` §8.6.
5. **Dependencies:** PyJWT (now 2.15.1) and the image `nginx:1.30-alpine`. Both are in the plan's stack, but neither is installed yet. One new secret, `ADMISSION_SECRET`, at least 32 bytes; with `ENVIRONMENT=prod` the API refuses to start with the default.
6. **The sold-out fast path moves to the queue.** The poll says "sold out" without Postgres, and requests without a token never reach it. A reserve still looks its key up first. Without a waiting room everything stays as it is. The
   alternative is faster, but a buyer with a lost `201` would be told "sold out".
7. **Three containers are an extra, not the default:** profile `scale`, nginx on port 8080. `make up` and port 8000 stay as they are, so earlier results remain comparable.
8. **Commits:** the same permission as before (`81 - …` to `89 - …`, fixes `81a - …`, never push)? Without it, you commit.

I recommend yes to all eight.

## Steps
| Step | Content |
|---|---|
| 81 | Merchant separation: session filter, test over all routes and tables, script that creates a merchant |
| 82 | Rate limit for the merchant API, with Redis down |
| 83 | Queue: join, poll, signed tickets, Lua scripts, poll times. Not usable yet |
| 84 | Reserve with admission token: the order of question 6, for both ways of storing answers |
| 85 | `admitter`: rate, pause when sold out, lost queue. From here on `waiting_room_enabled: true` is accepted |
| 86 | nginx, three containers, shutdown, connection numbers; profile `scale` |
| 87 | Load generator with several processes and a ceiling check; waiting-room load |
| 88 | Chaos: C3 behind nginx, new **C8** (kill the admitter), C1b with a queue |
| 89 | Measurements, ADR-0007 (waiting room) and ADR-0008 (merchants, nginx, scaling), report |

**Files:** new `app/services/waiting_room.py`, `rate_limit.py`, `app/api/v1/queue.py`, `app/lua/` (join, poll, admit, rate limit), `workers/admitter.py`, `infra/nginx/nginx.conf`, `scripts/create_tenant.py`. Changed: `deps.py`, `security.py`, services `reservations`,
`idempotency` and `sales`, the strategies (one new method: units left), config, Compose, `Dockerfile`, `Makefile`, `benchmark/`. **No migration:** all columns exist.

## Tests that prove it
- **Separation:** all routes, net on and off; one merchant with a used-up limit does not affect another.
- **Limit:** exact number under concurrency; Redis stopped; a burst of buyers does not touch the merchant's limit.
- **Queue:** joining 100 times at once gives one entry; the order survives an emptied Redis, buyer by buyer; forged and borrowed tickets.
- **Admitter:** two at once never exceed the rate; stopped before and after the script; sold out → a hold expires → exactly the next person is admitted.
- **Token, order forced:** expired token with stored answer, with the first request still uncommitted, and with a crashed `redis_lua` request. Each must give the original reservation.
- **nginx, with real containers:** a `POST` that was sent is never repeated (counted in the container); `docker stop` under load gives no error.
- As before, I put bugs back on purpose and check that a test catches each one.

## Risks
| Risk | Answer |
|---|---|
| `local_lock` does not oversell without a delay | Then that is the result, and it is reported (M1) |
| The laptop is too small for 3 containers plus client | The checks in question 10 show it. Correctness results stay valid |
| The new check breaks the old idempotency guarantees | It changes only sales with a waiting room. The existing tests must pass unchanged |
| Polling slows down buyers who are paying, in the same process | M4 measures reserve times with and without the queue |

## Done when
- Merchant A can neither see nor change anything of B, on every route.
- Every ending of question 6 gives the original answer.
- C3 behind nginx, C8 and C1b with a queue pass 3 of 3; the concurrency suite passes 20 of 20.
- M1 to M4 are recorded, each with its client check.

## Not in this phase
Verified customers · limits per address · protection between merchants during a sale without a waiting room · Prometheus, Grafana, Locust, `docs/benchmarks.md` (9).

## What you should be able to explain
1. Why the same customer always gets the same "random" place, and what that has to do with a lost Redis.
2. Why the token is checked after claiming the idempotency key, and which buyer would lose their reservation otherwise.
3. Why nginx may repeat a `POST` in one case but not in the other.
4. Why the rate limit lets requests through without Redis, while the stock answers `503`.
5. How you know that a benchmark measured the server and not the client.

---

# Report

## What was built
- **Merchants kept apart twice** (`app/db/merchant.py`): every query filters, and the session filters again or refuses. `scripts/create_tenant.py` makes a second merchant.
- **Rate limit** for the merchant API (`app/services/rate_limit.py`).
- **Waiting room**: `POST /v1/sales/{id}/queue`, `GET /v1/sales/{id}/queue/{ticket}`, header `X-Admission-Token` on reserve, worker `admitter`. Off by default.
- **`make scale`**: three API containers behind nginx on port 8080.
- **Load tools** (`benchmark/scale.py`, `waiting_room.py`, `load.py`) and five new chaos scenarios.
- **No migration.** New dependency: PyJWT 2.15.1. New image: `nginx:1.30-alpine`.

## The eight approved decisions
| # | Decision | Built as |
|---|---|---|
| 1 | Session filter and tests, no row-level security | As approved |
| 2 | Only the merchant API is limited; open without Redis | As approved. The check may take 0.5 s, not 0.1 s: a busy process switched its own limit off |
| 3 | `X-Customer-Id` stays unverified | As approved; stated as a known limit in ADR-0007 and `docs/plan.md` |
| 4 | The API signs the token; tickets carry their place | As approved |
| 5 | PyJWT, nginx, `ADMISSION_SECRET` | As approved, stricter by your rule 5: no default anywhere |
| 6 | Sold-out fast path moves to the queue | As approved |
| 7 | Three containers are an extra | As approved |
| 8 | Commits by Claude | `81` to `89`, `88a` and `89a` |

None of them weakens an invariant or goes beyond `docs/plan.md`.

## The owner's eight rules
| Rule | Proof |
|---|---|
| 1 Token order | `test_admission_order.py`: missing and forged tokens cause 0 SQL statements; an expired one replays, also while the first request is still uncommitted, and never begins anything |
| 2 Keyed shuffle | `test_admission.py`, `test_queue.py`: other secret, other places; no position before the start |
| 3 Pause after a wipe | No answer above 30 s; 35 s pause. Chaos C1q: admitted again after 37.8 · 37.2 · 37.0 s, in the right order |
| 4 Second filter | `test_merchant_separation.py`: without a merchant everything is refused, raw SQL and bulk updates too; an unclassified route fails the test |
| 5 Secret | No default; no start without it; not in logs or in settings errors |
| 6 10,000 polling | M4 |
| 7 Frozen container | M3 |
| 8 Known limits | Top of this document, ADR-0007, ADR-0008, `docs/plan.md` |

## Decisions I made on my own
`CLAUDE.md` D68 to D71. The ones to look at:
- **`least_conn` instead of taking turns** in nginx.
- **Postgres ends an API transaction that pauses for 5 s.** Otherwise a frozen container keeps the stock's row lock, and the healthy containers cannot sell.
- **An expired token may finish a crashed `redis_lua` request** only if Redis knows the reservation.
- **35 s instead of 32 s** after a lost queue, because of the clock below.

## Found while building
- **The clock of this laptop jumps.** Every 30 s the wall clock moved about 1.35 s forward, because WSL's monotonic clock runs too slowly. One admitter test failed under load because of it. The product is
  not affected: one clock decides, and a jump admits at most one second's worth. **All durations measured on this laptop are about 4% too short**, earlier phases probably too. Comparisons hold.
  *Added 2026-12-26: the error is not constant. Measured again, it was 9.3%, so these numbers cannot be corrected afterwards. Phase 9 measures again with a clock that is right.*
- **nginx gives a `504` without a second try** if a container's name disappears while a request is connecting to it. The connect timeout is therefore 0.3 s.
- One of my own chaos checks was wrong (admissions after a wipe). The product was right.

## M1: `local_lock` on three containers, no delay
2,000 buyers, 100 units, 10 bursts. **It oversold in 10 of 10.** Units sold too many: 193 · 194 · 186 · 192 · 188 · 194 · 193 · 165 · 191 · 176. So nearly three times the stock: each container has a lock of its own.
A run with an artificial delay was not needed.

## M2: one container against three, behind nginx
2,000 buyers at once. Requests per second, median of 3 (all three runs). Every run was correct.

| Strategy | Units | 1 container | 3 containers | Factor |
|---|---|---|---|---|
| `atomic` | 100 | 238 (238, 248, 218) | 475 (496, 475, 470) | 2.0 |
| `redis_lua` | 100 | 194 (197, 194, 170) | 487 (491, 487, 448) | 2.5 |
| `atomic` | 2,000 | 108 (109, 108, 106) | **128** (128, 125, 128) | **1.2** |
| `redis_lua` | 2,000 | 128 (128, 130, 109) | **304** (316, 304, 284) | **2.4** |

- **Most buyers refused (100 units):** the strategies are equal on three containers (475 and 487; the runs overlap). On one, `redis_lua` is slower, as in Phase 6.
- **Everybody succeeds (2,000 units):** `atomic` hardly gains anything. Every success needs the same row in Postgres, and more containers only wait together: each used 0.45 of a core. `redis_lua` has no
  such row, and its containers were busy (1.0 core).
- **Three containers never gave three times as much.** Postgres did not use a full core (0.5–0.65). I did not find out what limits the rest; with 100 units the containers were busy.
- **nginx costs nothing measurable:** one container directly 240 · 194 · 110 · 125, through nginx 238 · 194 · 108 · 128.

**Was the client the limit? No.** Alone it reached 1,946–1,964 per second with 4 processes; the runs used at most 25% of that. With 8 processes the medians stayed the same (489 · 494 · 127 · 304). The busiest client
process used 37% of a core.

**Postgres connections:** 71 at most, one of them the measuring script's. Calculated: 70.

## M3: C3 behind nginx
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
- **`docker stop` was not quite free of errors:** one `502`/`504` in six runs. The plan expected none. The buyer's repeat succeeded at once.
- In 18 runs no sent `POST` reached a second container.

## M4: 10,000 buyers in one waiting room
`redis_lua`, three containers, 50 admitted per second, one connection per buyer. One run of about four minutes; a trial run before it gave the same picture.

| | Result |
|---|---|
| Polls per second | 334 before the start, 312 during the sale, 729 in the busiest second |
| Counted by nginx / by the buyers | 66,358 / 66,317 requests; the rest are nginx's health checks and my status queries |
| Answer to a poll | median 2.2 ms, p99 7.4 ms, longest 96 ms (52,695 polls) |
| Admitted per second | 48.3 of 50 |
| Until an admitted buyer knew it | median 0.8 s, p99 3.1 s, longest 3.4 s |
| Reserve, meanwhile | median 15 ms, p99 35 ms (3,622) |
| Postgres transactions per second | 12.5 with nobody there, 13.6 with only polls. The polls themselves cause none (tested with a statement counter) |
| CPU, only polls | 0.28 of a core per API container, nginx 0.09, Redis 0.05 |

The plan had calculated 507 polls per second. Now nobody asks before their turn can come, so it is less, although the longest pause went down from 60 to 30 s. **100,000 buyers were not measured.**

## Chaos: 66 runs, 0 failed
All 13 scenarios three times, with `redis_lua` and, where it applies, `atomic`. Raw data: `benchmark/results/chaos-20261225T221555Z.json`. The new ones besides C3:

| | Strategy | Result |
|---|---|---|
| **C1q** Redis and its data deleted while buyers queue | `redis_lua` | Stock rebuilt, nobody admitted for 37 s, then in the old order |
| **C8** `admitter` killed for 8 s | both | Longest pause in admission 9.6–11.2 s, no wave afterwards |

## Tests
- **678 tests**, lint and types: passed before every commit (split into 10 parallel parts on scratch servers, so your dev database was not used).
- **Concurrency suite: 20 of 20 runs.**
- **Deliberate bugs: 66 of 67 caught**, 27 of 27 controls passed in the final round. The one that is not caught has no effect: without the check "before the start", the calculation of the rate still admits nobody. In the first
  round three more were not caught. Two now have a test; the third sat in a check that could never be reached, which I removed. Two tests also failed there without any bug, because of the clock.

## What it costs
Compared with `main`, taking turns: **0.98 ms more per reserve with `atomic`** (9.21 → 10.17 ms), **0.83 ms with `redis_lua`** (9.75 → 10.56 ms). Bursts of 400: 2.72 → 3.07 s and 2.35 → 2.63 s, so 12–13% longer. This is
the whole phase together; I did not measure its parts separately at the end.

## Not shown
- `make scale` itself was not started, so as not to touch your running stack. The chaos stack uses the same services and the same `nginx.conf`.
- More than 2,000 buyers at once, 100,000 waiting, several computers.

## Try it
```
make scale                                             # three containers, http://localhost:8080
uv run python -m scripts.create_tenant "Second shop"   # prints its API key once
make chaos ARGS="C3f --strategy atomic"                # freeze a container; own stack, about 2 minutes
```
For waiting rooms, first put `WAITING_ROOMS=on` and a secret into `.env` (the command is in `.env.example`).

## Commits
| Commit | Message |
|---|---|
| `5ce6fbe` | 81 - separate merchants twice: a session that refuses to work without a merchant, and a test over every route |
| `c5a4c04` | 82 - limit how often a merchant's programs may call the merchant API; without Redis nobody is refused |
| `fe90cdd` | 83 - add the queue: signed tickets that carry their place, polls that never touch Postgres, no secret without a refusal to start |
| `71e4a38` | 84 - require an admission token to reserve; an expired one can replay an answer but never begin a reservation |
| `f13b572` | 85 - add the admitter: lets buyers in at the sale's rate and only while there are units; waiting rooms can be used |
| `832db2d` | 86 - put nginx in front of three API containers; a sent POST is never repeated, and a frozen process loses its row locks |
| `ab794d2` | 87 - measure with several client processes and check that they are not the limit; 10,000 buyers in one waiting room |
| `4e5cb41` | 88 - chaos behind nginx: kill, stop and freeze a container; kill the admitter; wipe Redis while buyers queue |
| `374f408` | 88a - longer pause after a lost queue, because the clock of a laptop can jump; tests and load tools go by the clock that decides |
| `b8585c9` | 89 - record the measurements and chaos runs, add ADR-0007 and ADR-0008 and the phase report |
| this one | 89a - correct two statements in the phase report |

## Open
- For Phase 9: D50 (the lease in Postgres) with these numbers; a metric for requests that meet a dead container; whether nginx should wait less than 35 s.

## Pull request
**Title:** `Phase 8: merchant separation, rate limits, waiting room, three API containers`

```
## What
- Merchants kept apart twice: every query filters by tenant_id, and the session adds the filter again or refuses
  (raw SQL, plain tables, bulk updates). A test classifies every route.
- Rate limit per merchant for the merchant API (Lua token bucket). Open when Redis is down.
- Waiting room: keyed shuffle before the start, first come first served after it, signed tickets that bring the
  queue back after Redis lost it, admission tokens, admitter worker. Off by default.
- make scale: three API containers behind nginx. A POST that was sent is never repeated.
- Postgres ends API transactions that pause for 5 s, so a frozen container loses its row locks.

## Measured (one laptop, median of 3)
- local_lock on 3 containers: oversold in 10 of 10 bursts, by 165 to 194 units of 100.
- 1 -> 3 containers, 100 units: atomic 238 -> 475/s, redis_lua 194 -> 487/s.
- 1 -> 3 containers, 2,000 units: atomic 108 -> 128/s, redis_lua 128 -> 304/s.
- 10,000 waiting buyers: 312 to 334 polls/s, p99 7.4 ms.
- Each reserve is 0.8 to 1.0 ms slower than before.

## Known limits
- Customer ids are not verified: one person can hold many places in the queue.
- Buyer endpoints have no rate limit.
- A request that meets a frozen container waits 35 s.

## Checks
- 678 tests, concurrency suite 20 of 20, chaos 66 of 66, 66 of 67 deliberate bugs caught (one has no effect).

## To do after merging
- No migration. For waiting rooms: WAITING_ROOMS=on and ADMISSION_SECRET in .env (see .env.example).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```
