# ADR-0007: Waiting room: signed places, an admitter that creates nothing, answers before checks

Status: accepted (2026-12-25, Phase 8). Changes the original plan.

## Context
A sale can bring more buyers in one second than the API serves in a minute. Without a queue the fastest programs win and everybody else gets errors. The queue lives in the Redis that also holds the
stock, and that Redis can lose its data. `X-Customer-Id` is not verified.

## Decision

### 1. The queue is about load and fairness, never about correctness
If everything here fails, the strategies still do not oversell. A sale has a queue only with `waiting_room_enabled`.

### 2. Places
One sorted set per sale, one entry per customer id, keyed by the sale and not by `stock_epoch`: a rebuild of the stock (ADR-0006) does not touch the queue.
- **Before the start:** HMAC(secret, sale, customer), read as a number from 0 to 1. It looks random and is always the same for the same buyer. So joining early or twice changes nothing, and
  without the secret nobody can search for ids with good places.
- **After the start:** the time of arrival by Redis's clock, in microseconds. It is always greater than 1, so behind everybody who came before the start.

### 3. The buyer keeps the proof
The ticket is `place.signature`. If Redis loses the queue, the next poll puts the buyer back where they were. A ticket from before the start only says `e` (early): the API calculates the place again.
Before the start nobody is told a position, and the time of the next poll does not depend on it.

### 4. After a loss nobody is admitted for 35 s
No answer ever says "ask again in more than 30 s". So after 35 s everybody whose browser is still open has brought their place back. The 5 s on top are for clocks: on the laptop used here the wall
clock jumped 1.3 s every 30 s. A queue counts as lost if its key is missing; creating or resetting a sale creates it.

### 5. The admitter creates nothing
One Lua script does a whole round: calculate how many are due, move them from the queue to the admitted, note the time. It uses Redis's clock, and all of it happens or nothing. A second admitter finds
nobody due. **The API signs the token when the admitted buyer polls**, so no token can get lost, and the admitter does not need the secret.
- At most one second's worth is made up for after a pause, so there is no wave.
- Never more people per round than units available. None available, some held: pause, and go on when one comes back. Nothing held either: `SOLD_OUT`. Stock unknown or paused: pause, never "sold out".

### 6. An existing answer comes before every check of the token
| Token | Key known | Key new |
|---|---|---|
| Valid | Original answer | Normal reserve |
| Genuine, expired | Original answer | `403`, nothing saved |
| Missing or forged | `403`, Postgres not asked | the same |

- The check of the time sits **after** claiming the idempotency key, in the same transaction. Looking the key up first is not enough: the first request may not have committed yet, and the buyer would hear
  `403` although their reservation is about to exist. The `INSERT` of the key waits for it.
- An expired token may take over a `redis_lua` request that crashed (ADR-0003), but only to finish it. If Redis does not know the reservation, there is nothing to finish: `403`.
- The time is compared with Postgres's `now()`. A `403` is never stored. Checkout, release and orders need no token.

### 7. Polls
The answer says when to ask again: when the turn can come at the earliest (people ahead ÷ rate), between 2 and 30 s. A poll is one signature and one read-only script. It does not touch Postgres:
what the queue needs to know about a sale never changes, so each process reads it once.

### 8. The secret
`ADMISSION_SECRET`, at least 32 bytes, only in `.env`, no default anywhere. `WAITING_ROOMS=on` without it: the API does not start. Off, the default: such sales are refused. Places, tickets and tokens
each get a key of their own, derived from it.

## Alternatives
- **`ZADD` with a random number.** Lost with Redis, and joining again would be a new lottery ticket.
- **The admitter signs and stores tokens** (the original plan). A second copy of the secret, and tokens that die with Redis.
- **Waiting 5 s after a loss.** Enough for the front of the queue only.
- **Long polling, WebSockets.** One open request per waiting buyer.
- **`redis_lua`'s sold-out flag before everything else** (the original plan). A buyer whose `201` got lost would hear "sold out". Polls say it without Postgres instead.

## Consequences
- **Known limits: customer ids are not verified, and buyer endpoints have no rate limit.** One person can queue with a thousand made-up ids, and so also get around `per_customer_limit`. Anybody can use
  somebody else's id. Only a customer signed by the merchant's shop would solve that. `QUEUE_MAX_WAITING` (100,000 per sale, `503 QUEUE_FULL`) only protects Redis's memory: 100,000 entries took 8.8 MB.
- Admitted is not reserved. When units run out quickly, some admitted buyers get `409 SOLD_OUT`. Their token stays valid for 3 minutes, so they may try again.
- When single units come back, one more buyer per round is admitted until the unit is taken, so several may compete for it.
- After a wipe an admission that had expired can be used for one more turn: the note about it is gone.
- Whoever ignores the advice is slowed down only by nginx (one poll per second and ticket, ADR-0008). Without nginx by nothing.
- With 10,000 waiting buyers there were 312 polls per second during the sale, and 99% were answered within 7.4 ms ([measured](../experiments.md#10000-buyers-in-one-waiting-room)).
