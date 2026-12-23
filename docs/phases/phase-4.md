# Phase 4 — Idempotency (plan)

Status: **built 2026-12-23; all local checks pass; waiting for owner review, push and CI.** The result is at the end. Source: `docs/plan.md` §8.5, §11 Phase 4; decisions D1, D2, D16.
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

---

# Result (2026-12-23)

## What was built
- **Reserve is idempotent.** `Idempotency-Key` is required. The key, the hold and the stored answer commit in one transaction.
  `201`, `SOLD_OUT` and `CUSTOMER_LIMIT_REACHED` are replayed, with `Idempotency-Replayed: true`.
- **Lease mode**, tested directly, not used by an endpoint before Phase 5: 30 s lease, takeover, ownership check, giving up.
- **Cleanup** of keys older than 24 h in `expiry_worker`; the **admin reset** forgets a sale's keys; **I7** is now checked.
- **Burst:** a unique key per buyer; `--duplicates N` sends each request N times and fails if the answers differ.
- ADR-0003, and corrections to `docs/plan.md` §6, §8.5 and §11.

PostgreSQL behaved exactly as the plan assumed (step 41), so no design decision had to change.

## Decisions I made on my own
| Decision | Reason |
|---|---|
| A new key on a sale that is already `SOLD_OUT` is stored with its answer in one `INSERT` (43a, D31) | Your plan allowed it if the cost mattered, and it did: see the table |
| `locked_until` is also the proof that a lease is still yours; no extra token column (D32) | A takeover always sets a later time, so an old value can never match |
| The final lease transaction locks and checks the key **first**, then changes state (D32) | Keeps the lock order, and a late finisher stops before touching stock |
| Cleanup has its own loop in `expiry_worker`, 500 keys per transaction, and also runs once at start-up (D33) | A failing cleanup cannot stop hold expiry, or the other way round |
| Only errors marked as `Rejection` are stored | Forgetting the mark means "not stored", the safer mistake |
| Lease length is a constant, not a setting as the plan listed | Nothing uses it yet |
| Started Docker Desktop, which was off | The phase cannot be tested without it |
| Ran the test groups at the same time, on separate databases | Faster. A plain `make lint typecheck test` was also run at the end |

## Burst before and after
2,000 simultaneous buyers, 100 units, pool of 20, one API container. Seconds until the last answer, three runs each, measured by the
client on the development machine. These are sanity checks, not the Phase 9 benchmarks: identical code varied by up to about
1 s between runs.

| Strategy | Before Phase 4 | Step 43: rejections stored | Final, with 43a | Median, before → final |
|---|---|---|---|---|
| `naive` | 10.94 · 12.35 · 11.75 | 15.25 · 16.14 · 14.80 | 16.56 · 15.43 · 14.12 | 11.75 → 15.43 (+31%) |
| `local_lock` | 7.31 · 7.40 · 10.97 | 13.37 · 14.61 · 14.79 | 11.22 · 10.82 · 10.65 | 7.40 → 10.82 (+46%) |
| `pessimistic` | 7.01 · 7.28 · 6.85 | 11.29 · 9.27 · 10.20 | 8.00 · 7.93 · 8.00 | 7.01 → 8.00 (+14%) |
| `atomic` | 6.83 · 6.85 · 7.06 | 9.46 · 9.74 · 9.95 | 7.88 · 8.16 · 8.10 | 6.85 → 8.10 (+18%) |
| `optimistic` | 8.59 · 8.99 · 9.10 | 11.70 · 11.82 · 11.86 | 10.06 · 11.21 · 10.26 | 8.99 → 10.26 (+14%) |

- **Correctness did not change.** The four other strategies sold exactly 100 units in every run. `naive` oversold every time: by 1602,
  1713 and 1656 units before, by 1641, 1720 and 1567 at the end.
- The difference covers all of idempotency (key, answer, commit for every request), not only `SOLD_OUT`.
- `local_lock` pays most: the extra statements run while it holds its one lock per sale.

**With every request sent three times** (`--duplicates 3`, 6,000 requests, one run each):

| Strategy | Reservations | Replayed answers | Requests with different answers | Seconds |
|---|---|---|---|---|
| `naive` | 1743 (oversold) | 4000 | 0 | 37.20 |
| `local_lock` | 100 | 4000 | 0 | 32.21 |
| `pessimistic` | 100 | 4000 | 0 | 27.03 |
| `atomic` | 100 | 4000 | 0 | 28.05 |
| `optimistic` | 100 | 3940 (60 conflicts, which are not stored) | 0 | 30.87 |

## Test results
- `make lint typecheck test`: clean; **200 tests pass** (156 before the phase).
- Concurrency suite: **20 of 20 runs passed**, 74 tests each. Run as four parallel lanes of five, not as one `make test-concurrency`.
- Bugs put back on purpose: 10 of 10 are caught. One, a missing row lock in the lease mode, was **not** caught at first; the
  test was too weak and was fixed in 45a.
- Tried by hand on the real containers: same key → same reservation, `Idempotency-Replayed: true`; other body → `422`; no key → `422`.

## Commits
| Commit | Message |
|---|---|
| `e55c1ea` | 41 - test the PostgreSQL locking behaviour idempotency relies on |
| `c305ed9` | 42 - add the idempotency_keys table and its migration |
| `4de9947` | 43 - make reserve idempotent and send a unique key from the burst and tests |
| `84e81ae` | 43a - store a known sold-out answer with a single insert |
| `d6667b5` | 44 - clear idempotency keys on admin reset and check I7 |
| `d0018a0` | 45 - add the lease mode with takeover and ownership check |
| `e5d57f6` | 45a - make the lease test catch a missing row lock on the owner check |
| `5cbbeaf` | 46 - delete idempotency keys older than 24 hours in expiry_worker |
| `abe667c` | 47 - let the burst send duplicate requests and check their answers |
| `5952a17` | 48 - write ADR-0003 and correct the plan and CLAUDE.md |
| this one | 49 - write the Phase 4 report |

## What you should be able to explain
1. Why the key and the hold must be in one transaction, and why checkout cannot do that.
2. What a second identical request does while the first is still running, and what happens if the first one fails.
3. How a slow owner is stopped after someone else took over its lease.
4. Why a customer limit of 1 would have made the duplicate tests worthless.

## Open for Phase 5
Checkout must be safe to repeat, because a takeover repeats the provider call. The I7 query must learn that a stored `201` can
also be an order.

## Pull request
Title: `Phase 4: idempotency`

```markdown
## What
Reserve is now idempotent: sending the same request again with the same `Idempotency-Key` returns the original answer and has
no further effect (I7).

- `idempotency_keys` table, scoped per tenant, customer and key
- Reserve: the key, the hold and the stored answer commit in one transaction
- Lease mode for work a transaction cannot undo (30 s lease, takeover, ownership check). Tested directly; first used by checkout
  in Phase 5
- `expiry_worker` deletes keys older than 24 h; the admin reset clears a sale's keys; I7 is checked
- The burst sends unique keys, and `--duplicates N` repeats every request
- ADR-0003

## Breaking change
`POST /v1/sales/{id}/reservations` requires an `Idempotency-Key` header (1-255 printable ASCII characters, no spaces). Without it:
`422 VALIDATION_ERROR`.

## Cost
Every reserve, including a rejected one, now writes and commits. In local bursts of 2,000 requests the median time rose by 14-18%
for the database strategies and 46% for `local_lock`. Details in `docs/phases/phase-4.md`.

## Testing
- `make lint typecheck test`: 200 tests pass
- Concurrency suite: 20 of 20 runs pass
- Bursts: the four non-naive strategies are correct, also with every request sent three times; `naive` still oversells

## Deploying
Run `make migrate` (one new table) before starting the new API.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```
