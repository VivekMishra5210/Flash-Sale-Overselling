# Phase 5 — Orders + payments (plan)

Status: **approved 2026-12-23 with recommendations 1–3; being built.** Source: `docs/plan.md` §6, §8.2, §8.4, §8.5, §11 Phase 5; decisions D4, D8,
D9, D16. Rules: `CLAUDE.md`. Razorpay facts were read in its official docs on 2026-12-23 and are linked where used.

Goal: a hold becomes a paid order exactly once, even when the provider is slow, repeats itself, or reports out of order.

## The point that shapes this phase: we do not control when the money moves
Until now every change was ours, inside one transaction. Now the provider takes the money, tells us later by webhook, and may
tell us twice, late, or in the wrong order. So: **a webhook is a claim to check against our state, never a command.** Whatever
arrives, the result is one of three: confirmed once, already handled, or marked for refund. Money is never silently lost.

## Conflict with our plan: a failed payment is not the end (decision 1)
`docs/plan.md` §8.2 says: payment failed → order `FAILED`, hold released, units returned. Razorpay's docs say otherwise:
- after a failed attempt, "mark the attempt as failed and **keep the order open**"
  ([status recovery](https://razorpay.com/docs/payments/payment-gateway/payment-status-recovery/));
- `payment.failed` can be followed by `payment.captured` **for the same payment**, for example after a wrong UPI PIN
  ([payment webhooks](https://razorpay.com/docs/webhooks/payments/)).

With our plan, a buyer who mistypes a PIN loses the unit to someone else and is then charged. I recommend: a failure records the attempt
and changes nothing else. The buyer can retry until the hold expires (at most 5 minutes by default). Then the expiry worker
returns the units as today, and the order becomes `FAILED`.

## Checkout: `POST /v1/reservations/{id}/checkout`
Uses the Phase 4 lease. No transaction is open while we wait for the provider.
1. **Lease** on the `Idempotency-Key`.
2. **Transaction:** the hold is the buyer's and live → create our order (`PENDING_PAYMENT`), or find the existing one.
3. **Provider call**, only if our order has no provider order yet. Our order id is sent as `receipt`.
4. **Final transaction:** still our lease, hold still live → save the provider order, store the answer.

Safe to repeat at every point: `orders.reservation_id` is unique, and Razorpay returns the same order for the same receipt with
`unique_receipt: true` ([error handling](https://razorpay.com/docs/api/error-handling/)). That parameter is in two of their guides but not in
the create-order reference, so the test-mode run must confirm it. If it does not work, we look the order up by receipt.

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
| The event id is in a header, but the signature covers only the body ([docs](https://razorpay.com/docs/webhooks/validate-test/)). A manual retry also gets a new id | A copied webhook with a new id passes the duplicate check | The event id is only the first filter. Payment id, order status and conditional updates make a repeat harmless without it |
| Checking the signature on re-serialised JSON | Valid webhooks fail | Verify the raw bytes, before parsing |
| The mock provider's route stays open when Razorpay is used | Its known dev secret lets anyone "pay" | Only the configured provider's route exists |
| Late payment, but the overdue hold still counts as held | We refuse the buyer although their own unit is sitting there | Expire that hold first, then reserve through the normal strategy, in one transaction. The limit check comes with it |
| Webhook for an order we do not know | Money taken, nobody notices | Error logged and a non-2xx answer, so the provider retries |
| Provider times out after creating the order | A second provider order | Same receipt, same order |

## Decisions (approved 2026-12-23)
1. **A failed attempt keeps the order open** (above). Alternative: follow the plan; correct, but buyers who retry are punished.
2. **Provider order id on `orders`, and one `payments` row per attempt.** The plan puts both in one `payments` row, but one order can have
   several attempts. I4 becomes a database rule: one `CAPTURED` payment per order.
3. **One small static HTML page, dev-only, for the manual Razorpay run.** Test payments need their browser checkout. It is not a
   storefront; the plan excludes a UI, so I ask.
4. **Do you want to repeat the Phase 4 commit permission** (I commit per step: `51 - …`, `52 - …`)? Without it, you commit.

## Smaller choices
- **Lock order:** key or event → **order** → reservation → inventory → sale.
- **A late payment gets a new reservation**, and the order points to it. The expired one stays expired, so the ledger tells the truth.
- **`FAILED` is set by a small loop in `expiry_worker`** for unpaid orders whose hold is over. Nothing depends on when it runs: a late
  capture is handled the same from `PENDING_PAYMENT` or `FAILED`.
- **Provider down or slow** → `503 PAYMENT_PROVIDER_UNAVAILABLE`, not stored; the lease is given up, so the same key can retry at once.
  All attempts together stay well below the 30 s lease.
- **E-mail and phone are removed from the stored payload.** We never need them.
- **Free or very cheap products:** Razorpay's minimum is 100 paise ([create order](https://razorpay.com/docs/api/orders/create/)). Checkout below that
  → `422 AMOUNT_TOO_SMALL`.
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
55 webhooks and late payments · 56 order expiry, reset, I4 and I7 · 57 failure-rate and concurrency tests · 58 Razorpay provider and
manual-run guide · 59 ADR-0004, docs and report

## Files
| File | Purpose |
|---|---|
| `app/db/models/{order,payment,webhook,outbox}.py`, one migration | Tables and constraints |
| `app/services/{checkout,orders,outbox}.py`, `app/services/payments/{base,mock,razorpay}.py` | Flow; webhook handling; providers |
| `app/strategies/{base,postgres}.py` | `commit_sale`, expiring one hold |
| `app/api/v1/{orders,webhooks,reservations}.py`, `app/schemas/orders.py`, `app/main.py`, `app/api/deps.py` | Thin routes |
| `app/services/{invariants,sales}.py`, `workers/expiry_worker.py` | I4, I7, reset, `FAILED` |
| `mock_payment/` (`main.py`, `Dockerfile`), `docker-compose.yml`, `app/config.py`, `.env.example`, `pyproject.toml` | Service and settings |
| `scripts/razorpay_checkout.html`, `docs/razorpay-manual-run.md` | Manual run (decision 3) |
| `docs/decisions/0004-late-payments.md`, `docs/plan.md`, `CLAUDE.md` | ADR, corrections, status |

## Tests (real Postgres; Razorpay is never called)
- **Whole journey** with the real mock app: 30% failures, 20% duplicate webhooks, some webhooks after hold expiry; then every invariant
  holds and every captured payment belongs to a paid order or is marked for refund.
- **Checkout:** repeated, overlapping with the same or different keys, after a lease takeover, after a provider timeout →
  one order and one provider order. Hold expires during the provider call → `410 HOLD_EXPIRED`.
- **Webhook:** every row of the table above; wrong signature; same payment with a new event id; failed after captured.
- **Forced overlap:** capture against release, against expiry, and against a second capture of the same order.
- **Late payment:** unit free, sold out, customer limit reached, sale over; own overdue hold not yet collected.
- **Deadlocks:** webhooks, reserve, release and expiry under load.
- Razorpay signatures are made locally with a test secret. As before, I put each trap's bug back to confirm a test catches it.

## What I need from you
- A Razorpay **test-mode** account: key id, key secret and a webhook secret, placed in `.env` by you, never in chat.
- `ngrok` or `cloudflared` (neither is installed) and about 20 minutes for the manual run. Everything else can be built and merged
  before that; only this last check waits for you.

## Risks
| Risk | Mitigation |
|---|---|
| The largest phase so far | Razorpay comes last; steps 51–57 are complete and useful without it |
| Razorpay behaves differently from its docs (`unique_receipt`, signature format) | The manual run checks both; the fallback by receipt is in the plan |
| `naive` and `local_lock` confirm sales they do not have stock for | Expected. The invariant check must show it, not crash |
| The webhook must answer within 5 s or it is sent again ([docs](https://razorpay.com/docs/webhooks/best-practices/)) | One short transaction, no outside calls; a repeat is harmless |

## Done when
- Integration tests pass with 30% payment failures and 20% duplicate webhooks, and all invariants hold.
- Repeating checkout, also after a lease takeover, reuses the order and the provider order.
- One manual run works against Razorpay test mode.
- `make lint typecheck test` pass, the concurrency suite passes 20 runs, CI is green after the owner pushes.
