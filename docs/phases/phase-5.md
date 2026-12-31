# Phase 5 — Orders + payments (plan)

Status: **complete: merged into `main` (PR #6), CI green (confirmed 2026-12-24).** The result is at the end.
**Changed later:** this phase also built a provider for a real gateway, with a page to try it by hand. Both were removed in Phase 9, because payments use a
mock gateway only (D51). The results and test counts below are those of the day and include them.
Source: `docs/plan.md` §6, §8.2, §8.4, §8.5, §11 Phase 5; decisions D4, D8,
D9, D16. Rules: `CLAUDE.md`.

Goal: a hold becomes a paid order exactly once, even when the provider is slow, repeats itself, or reports out of order.

## The point that shapes this phase: we do not control when the money moves
Until now every change was ours, inside one transaction. Now the provider takes the money, tells us later by webhook, and may
tell us twice, late, or in the wrong order. So: **a webhook is a claim to check against our state, never a command.** Whatever
arrives, the result is one of three: confirmed once, already handled, or marked for refund. Money is never silently lost.

## Conflict with our plan: a failed payment is not the end (decision 1)
`docs/plan.md` §8.2 says: payment failed → order `FAILED`, hold released, units returned. Payment gateways may work differently:
- after a failed attempt the order stays open, and the buyer can try again;
- `payment.failed` can be followed by `payment.captured` **for the same payment**, for example after a wrong PIN.

With our plan, a buyer who mistypes a PIN loses the unit to someone else and is then charged. I recommend: a failure records the attempt
and changes nothing else. The buyer can retry until the hold expires (at most 5 minutes by default). Then the expiry worker
returns the units as today, and the order becomes `FAILED`.

## Checkout: `POST /v1/reservations/{id}/checkout`
Uses the Phase 4 lease. No transaction is open while we wait for the provider.
1. **Lease** on the `Idempotency-Key`.
2. **Transaction:** the hold is the buyer's and live → create our order (`PENDING_PAYMENT`), or find the existing one.
3. **Provider call**, only if our order has no provider order yet. Our order id is sent as `receipt`.
4. **Final transaction:** still our lease, hold still live → save the provider order, store the answer.

Safe to repeat at every point: `orders.reservation_id` is unique, and the gateway returns the same order for the same receipt.

## Webhook: `POST /v1/webhooks/payments/{provider}`
One transaction: record the event id → lock our order → apply the claim → outbox row. A crash rolls everything back and the
provider sends it again.

| Claim | Our state | Result |
|---|---|---|
| Captured | Hold live | Order `PAID`, reservation `CONFIRMED`, held → sold, ledger `SOLD`, `order.confirmed` |
| Captured | Hold over, sale still running | Try to take the units again, within the customer limit. Yes → as above; no → `REFUND_REQUIRED` |
| Captured | Hold over, sale over | `REFUND_REQUIRED`, `refund.required` |
| Captured, second payment | Order already `PAID` | Order stays `PAID`; the extra payment is marked for refund |
| Captured, wrong amount or currency | Any | `REFUND_REQUIRED`, logged as an error |
| Failed | Not yet paid | Attempt recorded, nothing else |
| Failed | That payment already captured | Ignored: it arrived out of order |

## Traps
| Trap | Consequence | Design |
|---|---|---|
| The event id is in a header, but the signature may cover only the body. A webhook sent again by hand may also get a new id | A copied webhook with a new id passes the duplicate check | The event id is only the first filter. Payment id, order status and conditional updates make a repeat harmless without it |
| Checking the signature on re-serialised JSON | Valid webhooks fail | Verify the raw bytes, before parsing |
| The mock's route stays open when another provider is used | Its known dev secret lets anyone "pay" | Only the configured provider's route exists |
| Late payment, but the overdue hold still counts as held | We refuse the buyer although their own unit is sitting there | Expire that hold first, then reserve through the normal strategy, in one transaction. The limit check comes with it |
| Webhook for an order we do not know | Money taken, nobody notices | Error logged and a non-2xx answer, so the provider retries |
| Provider times out after creating the order | A second provider order | Same receipt, same order |

## Decisions (approved 2026-12-23)
1. **A failed attempt keeps the order open** (above). Alternative: follow the plan; correct, but buyers who retry are punished.
2. **Provider order id on `orders`, and one `payments` row per attempt.** The plan puts both in one `payments` row, but one order can have
   several attempts. I4 becomes a database rule: one `CAPTURED` payment per order.
3. **One small page, dev-only, to try a real gateway by hand.** (Removed in Phase 9.)
4. **Do you want to repeat the Phase 4 commit permission** (I commit per step: `51 - …`, `52 - …`)? Without it, you commit.

## Smaller choices
- **Lock order:** key or event → **order** → reservation → inventory → sale.
- **A late payment gets a new reservation**, and the order points to it. The expired one stays expired, so the ledger tells the truth.
- **`FAILED` is set by a small loop in `expiry_worker`** for unpaid orders whose hold is over. Nothing depends on when it runs: a late
  capture is handled the same from `PENDING_PAYMENT` or `FAILED`.
- **Provider down or slow** → `503 PAYMENT_PROVIDER_UNAVAILABLE`, not stored; the lease is given up, so the same key can retry at once.
  All attempts together stay well below the 30 s lease.
- **E-mail and phone are removed from the stored payload.** We never need them.
- **Free or very cheap products:** gateways have a smallest amount; we use 100 paise. Checkout below that → `422 AMOUNT_TOO_SMALL`.
- `httpx` moves from the dev to the runtime dependencies. It is already in the approved stack; nothing new is installed.

## Mock provider
A separate FastAPI service in its own container. It creates orders (same receipt → same order), offers `POST /orders/{id}/pay` to play the
buyer, and sends signed webhooks, retrying on non-2xx. Knobs: latency, failure rate, duplicate rate, webhook delay, random seed.

## Scope
In: the four tables, checkout, webhooks, `GET /v1/orders/{id}`, both providers, late payments, `commit_sale` for the five strategies,
I4 checked, I7 extended to orders, admin reset, ADR-0004.

Not in: refunds themselves (D4) · asking the provider for a payment whose webhook never came (not in the plan; worth
considering in Phase 7) · outbox relay (7) · `redis_lua` (6) · load test of the whole journey (9).

## Steps
51 tables and migration · 52 `commit_sale` and late re-reserve in the strategies · 53 provider interface and mock service · 54 checkout ·
55 webhooks and late payments · 56 order expiry, reset, I4 and I7 · 57 failure-rate and concurrency tests · 58 a real gateway's provider
(removed in Phase 9) · 59 ADR-0004, docs and report

## Files
| File | Purpose |
|---|---|
| `app/db/models/{order,payment,webhook,outbox}.py`, one migration | Tables and constraints |
| `app/services/{checkout,orders,outbox}.py`, `app/services/payments/{base,mock}.py` | Flow; webhook handling; providers |
| `app/strategies/{base,postgres}.py` | `commit_sale`, expiring one hold |
| `app/api/v1/{orders,webhooks,reservations}.py`, `app/schemas/orders.py`, `app/main.py`, `app/api/deps.py` | Thin routes |
| `app/services/{invariants,sales}.py`, `workers/expiry_worker.py` | I4, I7, reset, `FAILED` |
| `mock_payment/` (`main.py`, `Dockerfile`), `docker-compose.yml`, `app/config.py`, `.env.example`, `pyproject.toml` | Service and settings |
| `docs/decisions/0004-late-payments.md`, `docs/plan.md`, `CLAUDE.md` | ADR, corrections, status |

## Tests (real Postgres; no real gateway is ever called)
- **Whole journey** with the real mock app: 30% failures, 20% duplicate webhooks, some webhooks after hold expiry; then every invariant
  holds and every captured payment belongs to a paid order or is marked for refund.
- **Checkout:** repeated, overlapping with the same or different keys, after a lease takeover, after a provider timeout →
  one order and one provider order. Hold expires during the provider call → `410 HOLD_EXPIRED`.
- **Webhook:** every row of the table above; wrong signature; same payment with a new event id; failed after captured.
- **Forced overlap:** capture against release, against expiry, and against a second capture of the same order.
- **Late payment:** unit free, sold out, customer limit reached, sale over; own overdue hold not yet collected.
- **Deadlocks:** webhooks, reserve, release and expiry under load.
- Signatures are made locally with a test secret. As before, I put each trap's bug back to confirm a test catches it.

## Risks
| Risk | Mitigation |
|---|---|
| The largest phase so far | The real gateway comes last; steps 51–57 are complete and useful without it |
| `naive` and `local_lock` confirm sales they do not have stock for | Expected. The invariant check must show it, not crash |
| A webhook that is not answered within a few seconds may be sent again | One short transaction, no outside calls; a repeat is harmless |

## Done when
- Integration tests pass with 30% payment failures and 20% duplicate webhooks, and all invariants hold.
- Repeating checkout, also after a lease takeover, reuses the order and the provider order.
- `make lint typecheck test` pass, the concurrency suite passes 20 runs, CI is green after the owner pushes.

---

# Result (2026-12-23)

## What was built
- **Checkout** (`POST /v1/reservations/{id}/checkout`): one order per hold, one provider order per order. The provider is called with no
  transaction open and a time limit (5 s, two attempts). Its failure is a `503` and is not stored.
- **Webhooks** (`POST /v1/webhooks/payments/{provider}`): signature over the raw body; provider order id, amount and currency compared with our
  order; one transaction for everything that follows. Repeats answer `204` and change nothing.
- **Late payments** take the units again through the normal strategy, or become `REFUND_REQUIRED` with a `refund.required` outbox row.
- **Four tables**, with a partial unique index that allows one captured payment per order. **I4 is checked**, I7 covers checkout.
- **Unpaid orders** become `FAILED` in a loop of `expiry_worker`. The admin reset removes orders, payments and outbox rows too.
- **Mock provider** as its own container; a provider for a real gateway and a page to try it
  (both removed in Phase 9). `GET /v1/orders/{id}` shows a buyer their order.
- ADR-0004, and corrections to `docs/plan.md`.

## Decisions I made on my own
| Decision | Reason |
|---|---|
| Losing to contention during a late payment answers `503` (D37) | The units may be there. The provider sends the event again; a refund would be wrong |
| `REFUND_REQUIRED` is final for an order; checkout then answers `409 ORDER_NOT_PAYABLE` (D38) | After a wrong amount, a second payment for the same order should not be invited |
| Unknown provider order → `404` and an error log; payment without any order → ignored with `2xx` (D39) | The first may be our money. The second cannot come from our checkout, and a gateway may stop sending after enough refusals |
| Payment settings are checked when the API starts, not in `Settings` (D40) | Workers load `Settings` too and must not need payment secrets |
| The mock is refused in production | Its secret is public |
| I7 and the admin reset moved from step 56 to step 54 | Checkout stores a second kind of `201`; without them step 54 would have been broken |
| Rebuilt the containers, applied the new migration to the dev database, and let one burst reset the demo sale | Needed to test on the real stack |

## The journey with an unhappy provider
**In the test suite** (`tests/integration/test_journey.py`): 70 buyers, 30 units, holds of 2 s, 30% failed attempts, 20% doubled webhooks, 25% of
webhooks 3 s late, so after the hold. Every checkout is sent twice at once. The expiry worker is the real one, in its own process, as in
production. One run each; the numbers vary between runs.

| Strategy | Captured / failed payments | Webhooks doubled / late | Orders paid / to refund / unpaid | Returned units lost | Invariants |
|---|---|---|---|---|---|
| `pessimistic` | 43 / 17 | 10 / 14 | 30 / 13 / 4 | 0 | all hold |
| `atomic` | 42 / 17 | 10 / 14 | 30 / 12 / 4 | 0 | all hold |
| `optimistic` | 47 / 18 | 11 / 14 | 30 / 17 / 10 | 0 | all hold |
| `local_lock` | 32 / 14 | 9 / 13 | 15 / 17 / 3 | **15 of 30** | **I2 and I5 violated, as expected** |

**`local_lock` is expected to fail here**, as `naive` is expected to oversell. Its lock exists only inside the API process, so it does not
stop the expiry worker. A reserve reads the counters, the worker returns units, and the reserve writes its old numbers back: the units stay
counted as held, but nobody holds them. They are lost, not sold twice, and every captured payment is still accounted for. The test asserts
exactly this: at least one unit lost, and I2 and I5 violated and nothing else. As in the `naive` tests, a pause (100 ms) between the read
and the write makes sure that the two overlap; without it the loss is rare, so the number of lost units says nothing about a real sale.
Ten more runs lost 14 to 16 units each, always with the same two violations; two more runs of each correct strategy lost none.

Until commit 59 this test ran expiry inside the API process, and there it shared the lock. That hid the problem; 59a corrects it.

`optimistic`: one more buyer got `410 HOLD_EXPIRED` at checkout, because its retries took longer than these very short holds, and 5
webhooks were refused with `503` and accepted when repeated.

**On the real containers**, over HTTP, with the real expiry worker and a database of its own (holds of 5 s, 20% of webhooks 8 s late):

| | `atomic`, 200 buyers, 80 units | `naive`, 100 buyers, 20 units |
|---|---|---|
| Captured payments | 96 | 85 |
| → on paid orders / marked for refund / lost | 79 / 17 / **0** | 85 / 0 / 0 |
| Failed attempts recorded | 43 of 43 | 38 of 38 |
| Units sold | 79 of 80 | **85 of 20** |
| Server errors | 0 | 0 |
| Invariants | I1–I7 hold | I1, I2, I5 violated, as expected |

## Test results
- `make lint typecheck test`: clean; **321 tests pass** (200 before the phase).
- Concurrency suite: **20 of 20 runs passed**, 128 tests each, as two parallel lanes of ten. An earlier attempt with four lanes does not count: only 7 of
  20 passed, because together the lanes needed more than Postgres's 100 connections (every failure traces back to that; no deadlocks).
- Bugs put back on purpose: 31, all caught. One (event id not checked) was **not** caught at first: the payment id and the order status
  already make a repeat harmless. A test was added.
- `make burst STRATEGY=atomic ARGS="--requests 500 --duplicates 3"` is still correct.

**Not tested:** anything against a real gateway.

## What you should be able to explain
1. Why no transaction may be open during the provider call, and what makes the call safe to repeat.
2. Why the event id alone does not stop duplicates, and what does.
3. What happens to a payment that arrives a minute after the hold expired, in each of the three cases.
4. Why a failed payment does not release the unit.
5. Why losing to contention must not lead to a refund.

## Open
- Phase 6: `redis_lua` checkout must first copy the hold into Postgres; `commit_sale` and `expire_hold` need a Redis version.
- Worth considering in Phase 7: asking the provider about a payment whose webhook never came, and deleting old `processed_webhooks`.
- The webhook route has no size or rate limit yet (rate limits are Phase 8).

## Pull request
Title: `Phase 5: orders and payments`

```markdown
## What
A hold can now be paid and becomes a confirmed order exactly once, even if the provider is slow, repeats itself or reports late.

- `orders`, `payments`, `processed_webhooks`, `outbox`; the database allows one captured payment per order
- Checkout: idempotent, one provider order per hold, no transaction open during the provider call
- Webhooks: signature over the raw body; order id, amount and currency checked; repeats have no effect
- Late payments take the units again within the customer limit, or are marked `REFUND_REQUIRED` with an outbox event
- Failed attempts keep the order open until the hold expires; unpaid orders are then closed by `expiry_worker`
- `mock_payment` service with failure, duplicate and delay knobs
- I4 is checked, I7 covers checkout
- ADR-0004

## Testing
- `make lint typecheck test`: 321 tests pass
- Concurrency suite: 20 of 20 runs pass
- Whole journey with 30% failed attempts, 20% duplicate webhooks and webhooks after hold expiry: all invariants hold for
  `pessimistic`, `atomic` and `optimistic`, with the expiry worker as a separate process. `local_lock` loses returned units there, and
  the test expects that. With all four, every captured payment is on a paid order or marked for refund
- No real gateway is called by tests

## Deploying
Run `make migrate` (four new tables) before starting the new API. The mock gateway is refused when `ENVIRONMENT=prod`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```
