# ADR-0004: Payments: a webhook is a claim, and money is never lost

Status: accepted (2026-12-23, Phase 5)

## Context
We do not control when money moves. The provider takes it and tells us afterwards, by webhook: perhaps twice, late, in the wrong
order, or about an amount we did not ask for. By then the hold may be over and the units sold to someone else. A failed
payment may not be final either: with some gateways the order stays payable, and `payment.failed` can be followed by `payment.captured` for the
same payment. We use a mock gateway only ([D51](README.md#payments)), but the design prepares for the worst case.

## Decision
Every captured payment ends in one of two places: on a `PAID` order that has its units, or marked `REFUND_REQUIRED` with a
`refund.required` outbox event.

### Applying an event
One transaction: event id → lock the order → check the claim → payment, order, reservation, stock, ledger, outbox. A crash undoes all of
it, including the event id, so the repeated delivery starts from the beginning.

| Claim | Our state | Result |
|---|---|---|
| Captured | Hold live | `PAID`; held → sold |
| Captured | Hold over, sale running | Take the units again: yes → `PAID`; sold out or customer limit reached → `REFUND_REQUIRED` |
| Captured | Hold over, sale over | `REFUND_REQUIRED` |
| Captured | Order already `PAID` or `REFUND_REQUIRED` | Order unchanged; this payment is marked for refund |
| Captured, wrong amount or currency | Any | Never confirmed; payment marked for refund, error logged |
| Failed | Any | Attempt recorded. It never changes the order or a captured payment |
| Captured | Payment known from another order | Error logged, `409` |
| Any | Provider order unknown | Error logged, `404` |

### Three filters against repeats
1. The event id (`processed_webhooks`). Not enough: the signature may cover only the body, not the header that carries the id. So it is with our mock.
2. The payment id: a payment that was captured before is not applied again.
3. The order's row lock and status, and a partial unique index: at most one `CAPTURED` payment per order.

### Taking units again
- The old hold is expired first, in the same transaction. The worker may not have collected it yet, and then the buyer would be
  refused because of their own hold.
- Then the normal `reserve` of the chosen strategy, so stock and customer limit are checked as for anyone else.
- The result is a **new** reservation, and the order points to it. The old one stays `EXPIRED` or `RELEASED`, so the ledger tells what
  really happened.
- Losing to contention is not a "no": the transaction rolls back and the provider gets `503`, so it sends the event again.

### Failed attempts and unpaid orders
A failed attempt changes nothing else. The buyer can retry until the hold expires. Then the units return as for any hold, and a loop in
`expiry_worker` marks the order `FAILED`. That is information, not a lock: a late payment is treated the same from `FAILED` as from
`PENDING_PAYMENT`.

### Checkout
It uses the lease of ADR-0003. Our order is committed **before** the provider is called, and no transaction is open during the call.
Our order id is the provider's `receipt`, so repeating the call returns the same provider order.

| Stored and replayed | Not stored |
|---|---|
| `201`, `HOLD_EXPIRED`, `HOLD_RELEASED` (410), `ALREADY_PAID`, `ORDER_NOT_PAYABLE` (409) | `PAYMENT_PROVIDER_UNAVAILABLE` (503), `AMOUNT_TOO_SMALL` (422), `404` |

**Lock order: key or event → order → reservation → inventory → sale** (extends ADR-0003 and ADR-0005).

## Alternatives
- **Failed payment → order `FAILED`, units returned** (the original plan). A mistyped PIN would cost the buyer the unit, and they could
  still be charged for it afterwards.
- **Refund every late payment.** Simpler, but it refuses buyers whose unit is still free.
- **Reopen the old reservation.** One row less, but an expired hold would come back to life and the ledger would no longer explain
  the counters.
- **Trust the browser's success callback.** It can be forged or never arrive. It is not used.
- **Answer 2xx to unknown orders.** Quiet, but money could vanish without anyone noticing.

## Consequences
- An event we refuse is sent again. A gateway may stop sending altogether after enough refusals, so its account must not be shared with another
  application that creates orders.
  Payments without any order are ignored with a 2xx.
- After a payment with a wrong amount the order can no longer be paid, even while the hold is live.
- If a webhook never arrives, the reconciler finds the payment by asking the provider (Phase 7, ADR-0006).
- Refunds are only announced, not made ([D4](README.md#payments)).
- With 30% failed attempts and 20% doubled webhooks, every captured payment ended on a paid order or was marked for refund ([measured](../experiments.md#the-journey-with-an-unhappy-provider)).
- `processed_webhooks` grows without limit. Rows older than the provider's retry period could be deleted.
- `naive` sells units it does not have, and now also takes the money for them. I1, I2 and I5 show it; I4 still passes.

Tests: `tests/integration/test_webhooks.py`, `test_checkout.py`, `test_journey.py`, `tests/concurrency/test_webhooks.py`,
`test_checkout.py`, `test_commit_sale.py`, `test_payment_deadlocks.py`, `test_mock_provider.py`.

## Amendment (Phase 6): an unpaid order is closed by how its hold ended
`fail_unpaid_orders` used the hold's deadline. With `redis_lua`, a hold may be sold in Redis while Postgres still says `HELD`, so the deadline proves nothing. For
every strategy an order is now closed once its reservation is `EXPIRED` or `RELEASED`, and for `redis_lua` only if Redis has sold it nothing. See ADR-0002.

## Amendment (Phase 7): asking the provider, and lost holds
- A payment found by asking is handled by the same function as a webhook, so everything above applies to it.
- **"Redis does not know this hold" is not "the hold has ended".** Before Phase 7, a payment in time was marked for refund if Redis had lost the hold and the sale
  was over. It now answers `503` until the reconciler has rebuilt the sale. See ADR-0006.
