# ADR-0008: Merchants kept apart twice; three API containers behind nginx

Status: accepted (2026-12-25, Phase 8).

## Decision

### 1. Two nets between merchants
1. **Every query filters by `tenant_id` itself.** The merchant comes from the API key, or for buyers and webhooks from the sale, reservation or order. Never from a body or URL. Somebody else's thing is
   the same `404` as one that never existed.
2. **The session filters too** (`app/db/merchant.py`). It refuses merchants' tables until it knows for whom it works. `one_merchant()` adds `tenant_id = …` to every select, update and delete, subqueries
   included. What cannot be filtered is refused: raw SQL, plain tables, aliases, bulk updates. `all_merchants()` is said explicitly: workers, admin, tools, and the one query that finds the owner.

A test takes the routes from the app: one that is not classified fails it. Merchant routes run with both nets and with only the first, so the second cannot hide a hole in the first. Another test lists
every file that may see all merchants.

**Not covered by the second net:** the values of an `INSERT` statement, and a statement that uses both the class and the plain table of the same table.

### 2. Rate limit for the merchant API only
A token bucket per merchant in one Lua script, one second's worth, `429 RATE_LIMITED`. Checked after the key, so nobody can use up another merchant's limit. **Buyers do not count**: a successful sale must not
lock its merchant out. **Without Redis everybody is let through** (warning in the log, at most 0.5 s, then 1 s without asking): refusing all would be worse than no limit. The stock does the opposite,
because there a guess sells a unit twice.

### 3. nginx repeats only what cannot have happened
| Situation | Another container? |
|---|---|
| No connection | Yes, any method: it never arrived |
| Connection lost after sending, `GET` and `DELETE` | Yes, once |
| The same, `POST` | **No.** `502` or `504` with `retryable: true`. The buyer repeats it with the same key |
| Our own `4xx` or `5xx` | No |

This is nginx's default. `non_idempotent` must never be added: reserve and checkout could take it, but creating a sale has no key.

- **`least_conn`, not taking turns.** A frozen container accepts connections and never answers. By turns it would get a third of all requests for up to 35 s; this way about as many as the others have open.
- **Read timeout 35 s**, longer than our own 30 s for a database connection, so a busy container answers for itself.
- **Containers are found by one name** in Docker's DNS, asked every 2 s. A request that is just connecting to a dead container when the name changes gets a `504` and no second try. The connect
  timeout of 0.3 s keeps that window small.
- **A failed lookup is repeated after 1 s** (`resolver_timeout`, added in Phase 9). With nginx's default it kept the old addresses for 30 s, so replaced containers stayed unknown although they were healthy; in the worst case every buyer got a `502`.
- **Shutdown:** uvicorn goes on answering for 3 s while closing each connection, then finishes within 5 s, inside Docker's 10 s. Idle connections stay open 75 s, longer than nginx's 60 s.

- **Polls are never logged**, because their path contains the ticket. Decided by the path for the whole server (since Phase 9): refused and failed polls are answered from another location, where a setting of the poll's
  location does not count.

### 4. A frozen process loses its locks
If a container freezes inside a transaction, its row locks stay, and **every other container waits** for the stock of that sale. The API's connections therefore set
`idle_in_transaction_session_timeout` to 5 s. Nothing of ours pauses that long inside a transaction: the provider is never called there, and Redis gets 2 s.

### 5. Connections to Postgres
Three API containers × 21, five workers × 1, the reconciler 2: **70 at most** of the 97 that Postgres gives us. A fourth container fits (91), a fifth does not. Polls need none.

### 6. Three containers are an extra
`make scale`, port 8080. `make up` stays one container on port 8000, so earlier results remain comparable.

## Alternatives
- **Row-level security in Postgres.** Stronger: it covers raw SQL. But our user is a superuser, who always bypasses it. It needs a second role and a setting in each transaction, for five merchant routes.
  Worth it once merchants get more of the API.
- **A limit per address.** A mobile network puts thousands of buyers behind one.
- **`max_fails=1`.** One slow answer would take a third of the capacity away.
- **Fixed addresses instead of DNS.** No window for a `504`, but a network range that can collide with others on the same computer.

## Consequences
- **Buyer endpoints have no rate limit** (known limit, see ADR-0007). A sale without a waiting room can slow down other merchants, who share containers and Postgres.
- nginx's free version notices a broken container only through real requests. A request that meets a frozen one waits 35 s for its `504`.
  In five of six runs these were 1 to 6 requests, **in one run 29**. Most likely the container froze there while it held the stock's row lock: requests piled up everywhere, and `least_conn` had
  no reason to avoid it. Only a shorter read timeout or active health checks would help ([measured](../experiments.md#a-container-killed-stopped-or-frozen)).
- A process that dies during a request leaves its idempotency lease behind (`redis_lua` reserve, every checkout). That buyer hears `REQUEST_IN_PROGRESS` for up to 30 s (measured: 28.6–28.9 s). This is
  not new, only measured now (ADR-0003).
- The second net and the other checks of this phase cost about 0.8–1.0 ms per reserve; bursts of 400 took 12–13% longer (old and new code taking turns, [measured](../experiments.md#what-merchants-and-the-waiting-room-cost)).
- An in-process lock (`local_lock`) is worthless with more than one container. It oversold in 10 of 10 bursts ([measured](../experiments.md#local_lock-on-three-containers)).
