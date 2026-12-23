# Phase 4 — Idempotency (plan)

Status: **approved 2026-12-23 with all three recommendations; being built.** Source: `docs/plan.md` §8.5, §11 Phase 4; decisions D1, D2, D16.
Rules: `CLAUDE.md`.

Goal: a buyer whose connection drops can send the same reserve request again and get the same answer, not a second hold.

## The point that shapes this phase: the key and the hold must commit together
If the key is saved before the hold, a crash in between leaves a key without a result. If it is saved after, a crash leaves a
hold that the retry creates again. In one transaction neither can happen. That is why the service owns the transaction
(ADR-0001).

Checkout cannot work like this: it calls a payment provider in the middle, and a database transaction cannot undo that call
(nor should it stay open during it). Hence the second mode, a lease.

## Mode 1: same transaction (reserve, all current strategies)
1. Read the sale, which gives us the tenant. Unknown sale → `404`, nothing stored.
2. `INSERT` the key `ON CONFLICT DO NOTHING`. This is the first **write**, before the sale's status is checked, so a retry gets
   its original `201` even if the sale has ended since.
3. Inserted → run the reservation, save the response on the key row, commit.
4. Not inserted → read the stored row: same hash → replay it; different hash → `422 IDEMPOTENCY_KEY_REUSED`.

Two duplicates at once: the second `INSERT` waits for the first transaction. If that commits, the second inserts nothing and
its next statement sees the stored response. If it rolls back, the second inserts the key and does the work itself
([Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html),
[unique checks](https://www.postgresql.org/docs/16/index-unique-checks.html)).

## Mode 2: lease (checkout in Phase 5, `redis_lua` reserve in Phase 6)
1. Short transaction: insert the key as `IN_PROGRESS` with `locked_until = now() + 30 s`.
2. Do the work.
3. Final transaction: the state change, the response and `COMPLETED` together.

A duplicate during the lease gets `409 REQUEST_IN_PROGRESS` with `"retryable": true` and `Retry-After`. After the lease expires, one
duplicate may take over with a conditional `UPDATE`.

## Traps
| Trap | Consequence | Design |
|---|---|---|
| Errors are raised inside the transaction today, which rolls it back | `409 SOLD_OUT` could never be stored | Final rejections are saved and committed first, then raised. Strategies already promise "change nothing" even if the caller commits |
| Slow owner A loses its lease to B, then finishes | Both complete; A overwrites B's result | A may complete only if `locked_until` is still the value it set. Otherwise its whole final transaction rolls back |
| The key row disappears between the failed `INSERT` and the read (cleanup, or a lease given up) | Crash on a missing row | Answer `409 REQUEST_IN_PROGRESS`; the client's retry starts fresh |
| Testing duplicates with a customer limit of 1 | The limit hides a broken key check, and the test passes for the wrong reason | Duplicate tests use a higher limit |

## Scope
In: table, service with both modes, reserve endpoint, cleanup of old keys, partial I7 check, burst with duplicates, ADR-0003.

Not in: the checkout endpoint does not exist until Phase 5, so **the lease mode is built and tested here but no endpoint uses it
yet**. Release needs no key (already safe to repeat). Product and sale creation are not covered by the plan's §8.5.

## API change (breaking)
`POST /v1/sales/{id}/reservations` now requires `Idempotency-Key` (1–255 printable ASCII characters, no spaces). Missing or malformed →
`422 VALIDATION_ERROR`, like `X-Customer-Id`. Replayed responses carry the header `Idempotency-Replayed: true`.

| Outcome | Stored and replayed? |
|---|---|
| `201`, `409 SOLD_OUT`, `409 CUSTOMER_LIMIT_REACHED` | Yes |
| `409 SALE_NOT_LIVE` | **No** (decision 1) |
| `409 RESERVATION_CONFLICT`, `404 SALE_NOT_FOUND`, `409 REQUEST_IN_PROGRESS`, all `422`, `5xx` | No |

## Decisions (approved 2026-12-23)
1. **`SALE_NOT_LIVE` is not stored.** The plan does not mention it. A buyer who clicks a second early and retries with the same key
   would otherwise get "not live" for 24 hours. Not storing it is safe, because nothing changed.
2. **Old keys are deleted by `expiry_worker`**, about once a minute, in batches, after 24 h. The plan names no owner for this. A
   failure is logged and does not stop expiry. Rejected: a separate container for one `DELETE`. A late cleanup only
   means a key is remembered longer.
3. **One extra column, `sale_id`** (nullable, indexed), not in the plan's table. The admin reset needs it to delete a sale's keys,
   otherwise they replay holds that no longer exist; the I7 check needs it too.

## Smaller choices
- **The hash covers the validated body**, not the raw bytes: spacing, key order, or sending the default quantity
  explicitly do not count as a different request. It also covers method and path, so one key on two sales → `422`.
- **A replay is the original answer, not the current state.** It can say `HELD` for a hold that has expired since.
- **Replayed errors carry the current `request_id`**, so support can find the right log line. All other fields are unchanged.
- **I7 can only partly be checked from data:** every stored `201` must name its own existing reservation of that customer. The check
  reports exactly that; the rest is proven by the tests and the burst.
- **Lock order becomes key → reservation → inventory → sale.** Cleanup uses `SKIP LOCKED` and never touches a live lease.

## Steps (one commit each)
41 locking test on real Postgres · 42 table and migration · 43 idempotent reserve, with burst and tests · 44 admin reset and
I7 · 45 lease mode · 46 cleanup of old keys · 47 burst with duplicates · 48 ADR-0003 and plan corrections · 49 final report

## Files
| File | Purpose |
|---|---|
| `app/db/models/idempotency.py`, `migrations/versions/<rev>_idempotency_keys.py` | Table, CHECKs (`COMPLETED` has a response, `IN_PROGRESS` has a lease), indexes, downgrade |
| `app/services/idempotency.py` | Hash, claim, replay, complete, lease, takeover, give up, cleanup |
| `app/services/reservations.py` | Reserve inside mode 1 |
| `app/api/deps.py`, `app/api/v1/reservations.py`, `app/core/errors.py` | Header; replay header; errors can carry headers |
| `app/services/{sales,invariants}.py` | Reset deletes the sale's keys; I7 |
| `workers/expiry_worker.py`, `app/config.py`, `.env.example`, `docker-compose.yml` | Cleanup; lease length, retention and cleanup interval settings |
| `benchmark/burst.py` | Sends a key per buyer; `--duplicates N` sends each request N times and checks that one key gives one reservation |
| `tests/` | See below; existing reserve calls gain a key |
| `docs/decisions/0003-idempotency.md`, `docs/plan.md`, `CLAUDE.md` | ADR; plan corrections (step order, lease ownership check, checkout in Phase 5); status |

No new dependencies.

## Tests (real Postgres)
- **Concurrency, every strategy:** many duplicates with one key → one reservation, identical bodies, all invariants.
- **Forced overlap:** the duplicate is confirmed to be waiting on the key, then the first request commits (→ replay) or rolls back
  (→ the duplicate reserves).
- **Replay:** `201` after the sale ended and after the hold was released; `SOLD_OUT` even after stock returned; a new key then succeeds.
- **Not stored:** the same key succeeds after `SALE_NOT_LIVE` and after `RESERVATION_CONFLICT`.
- **Keys:** other body or other sale → `422`; two customers, or two tenants, with the same key do not collide.
- **Lease:** live lease → `409`; two takeovers of an expired lease → one wins; the old owner cannot complete or give up
  the new owner's lease; a non-final error frees the key at once.
- **Cleanup:** deletes only old keys, keeps live leases, and a failure does not stop hold expiry.
- As before, I put each trap's bug back to confirm a test catches it.

## Risks
| Risk | Mitigation |
|---|---|
| **Rejected buyers now cost a write.** Since Phase 3 a sold-out sale turned them away with one read; storing `SOLD_OUT` (D16) adds an insert, an update and a commit | Run one burst per strategy before and after and report both. If it matters, a rejection known from the sale's status can be stored with a single insert |
| Waiting duplicates each occupy a database connection (pool of 20) | They wait only as long as the first request runs; rate limits come in Phase 8 |
| The lease mode has no real user until Phase 5 and may need changes there | Keep it small; test it with a real state change, not a stub |
| The locking behaviour above came from the docs, not from a run | Step 41 tested it on PostgreSQL 16: it behaves as described. The test stays in the suite (`tests/concurrency/test_postgres_locking.py`) |

## Done when
- Tests prove: concurrent duplicates create exactly one reservation; a different body returns `422`; two customers with the same
  key do not collide; an expired lease can be taken over, and its old owner can no longer complete.
- `make test-concurrency` passes 20 runs in a row.
- `make burst ARGS="--duplicates 3"` is correct for the four non-naive strategies; `naive` still oversells.
- `make lint typecheck test` pass locally; CI is green after the owner pushes.
