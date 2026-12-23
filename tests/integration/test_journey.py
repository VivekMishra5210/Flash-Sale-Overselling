"""Buyers go through the whole journey while the payment provider misbehaves: 30% of the payment
attempts fail, 20% of the webhooks come twice, and some come after the hold has expired.

The mock's own books are the reference: every payment it captured must be on a paid order or marked
for refund.
"""

import asyncio
import random
import uuid
from collections import Counter
from contextlib import suppress
from dataclasses import dataclass, field

import httpx
import pytest
import structlog
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db.models import Order, OutboxEvent, Payment, Sale
from mock_payment.main import MockSettings
from tests.concurrency.helpers import report_for
from tests.conftest import SaleFactory
from tests.payments import all_webhooks_delivered, shop_and_provider, strategy_of
from workers import expiry_worker
from workers.common import WorkerContext

logger = structlog.stdlib.get_logger(__name__)
Sessions = async_sessionmaker[AsyncSession]

HOLD_S = 2
DELAY_MS = 3000  # past the end of every hold
UNHAPPY = MockSettings(
    failure_rate=0.3, duplicate_rate=0.2, delay_rate=0.25, delay_ms=DELAY_MS, latency_ms=5, seed=5
)


@dataclass
class Tally:
    counts: Counter[str] = field(default_factory=Counter)
    server_errors: list[str] = field(default_factory=list)

    def note(self, response: httpx.Response) -> httpx.Response:
        if response.status_code >= 500:
            self.server_errors.append(response.text)
        return response


async def buyer(
    shop: httpx.AsyncClient,
    provider: httpx.AsyncClient,
    sale_id: uuid.UUID,
    number: int,
    tally: Tally,
) -> None:
    """Tries for a unit until the sale is really sold out; pays, with retries, or walks away."""
    rng = random.Random(number)
    customer = {"X-Customer-Id": f"buyer-{number}"}

    def new_key() -> dict[str, str]:
        return {**customer, "Idempotency-Key": str(uuid.uuid4())}

    await asyncio.sleep(rng.uniform(0, 1.5))
    for _ in range(12):
        reserved = tally.note(
            await shop.post(
                f"/v1/sales/{sale_id}/reservations", json={"quantity": 1}, headers=new_key()
            )
        )
        if reserved.status_code == 201:
            break
        await asyncio.sleep(rng.uniform(0.2, 0.5))
    else:
        tally.counts["no unit"] += 1
        return

    hold = f"/v1/reservations/{reserved.json()['id']}"
    key = new_key()
    # An impatient buyer: the same request twice at once.
    answers = [
        tally.note(answer)
        for answer in await asyncio.gather(
            *(shop.post(f"{hold}/checkout", headers=key) for _ in range(2))
        )
    ]
    started = [answer.json() for answer in answers if answer.status_code == 201]
    if not started:
        tally.counts["checkout refused: " + "+".join(a.json()["code"] for a in answers)] += 1
        return
    if rng.random() < 0.15:
        tally.counts["left without paying"] += 1
        return
    assert all(order["id"] == started[0]["id"] for order in started)
    for _ in range(4):
        paid = await provider.post(f"/orders/{started[0]['provider_order_id']}/pay")
        if paid.json()["status"] == "captured":
            tally.counts["paid"] += 1
            break
        await asyncio.sleep(rng.uniform(0, 0.2))
    else:
        tally.counts["gave up paying"] += 1
    if rng.random() < 0.15:  # changes their mind, perhaps after having paid
        tally.note(await shop.delete(hold, headers=customer))


@pytest.mark.parametrize("strategy", ["local_lock", "pessimistic", "atomic", "optimistic"])
async def test_every_captured_payment_is_accounted_for(
    settings: Settings, sessionmaker: Sessions, make_sale: SaleFactory, strategy: str
) -> None:
    chosen = settings.model_copy(update={"inventory_strategy": strategy})
    sale_id = await make_sale(units=30)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.id == sale_id).values(hold_ttl_seconds=HOLD_S)
        )
    tally = Tally()
    async with shop_and_provider(chosen, UNHAPPY) as (shop, provider):
        context = WorkerContext(chosen, sessionmaker, strategy_of(shop), asyncio.Event())

        async def expire() -> None:
            # The real worker is another process and takes no `local_lock`: that strategy can lose
            # returned units to it (tests/concurrency/test_returning_stock.py). Here the API's lock
            # makes it the single writer it needs to be. For the others the guard does nothing.
            async with context.strategy.guard(sale_id):
                await expiry_worker.tick(context)

        async def worker() -> None:
            while not context.stop.is_set():
                await expire()
                await expiry_worker.fail_unpaid_orders(context)
                with suppress(TimeoutError):
                    await asyncio.wait_for(context.stop.wait(), 0.1)

        working = asyncio.create_task(worker())
        await asyncio.gather(*(buyer(shop, provider, sale_id, n, tally) for n in range(70)))
        await all_webhooks_delivered(provider)
        await asyncio.sleep(HOLD_S)  # the last unpaid holds run out
        await expire()
        await expiry_worker.fail_unpaid_orders(context)
        context.stop.set()
        await working  # raises if a tick failed, for example with a deadlock
        stats = (await provider.get("/stats")).json()

    async with sessionmaker() as session:
        orders = Counter(
            await session.scalars(select(Order.status).where(Order.sale_id == sale_id))
        )
        payments = {
            row.provider_payment_id: (row.payment, row.order)
            for row in await session.execute(
                select(
                    Payment.provider_payment_id,
                    Payment.status.label("payment"),
                    Order.status.label("order"),
                )
                .join(Order, Order.id == Payment.order_id)
                .where(Order.sale_id == sale_id)
            )
        }
        outbox = Counter(
            await session.scalars(
                select(OutboxEvent.event_type)
                .join(Order, Order.id == OutboxEvent.aggregate_id)
                .where(Order.sale_id == sale_id)
            )
        )
    report = await report_for(sessionmaker, sale_id)
    s = report.snapshot
    logger.info(  # shown by `uv run pytest -s`
        "JOURNEY",
        strategy=strategy,
        buyers=dict(tally.counts),
        payments_captured=len(stats["captured"]),
        payments_failed=len(stats["failed"]),
        webhooks_doubled=stats["duplicated_webhooks"],
        webhooks_delayed=stats["delayed_webhooks"],
        webhooks_redelivered=stats["redelivered_webhooks"],
        orders=dict(orders),
        reservations=s.reservations,
        stock=f"{s.available}+{s.held}+{s.sold} of {s.total_units}",
        invariants_ok=report.ok,
    )

    assert report.ok, report.checks
    assert s.held == 0
    assert tally.server_errors == []
    assert stats["undelivered_webhooks"] == 0
    if strategy != "optimistic":  # which may ask for a repeat when it loses too often
        assert stats["redelivered_webhooks"] == 0
    # Compared with the provider's books, payment by payment.
    settled = {("CAPTURED", "PAID"), ("REFUND_REQUIRED", "REFUND_REQUIRED")}
    assert {payments[payment] for payment in stats["captured"]} <= settled
    assert {payments[payment][0] for payment in stats["failed"]} == {"FAILED"}
    assert len(payments) == len(stats["captured"]) + len(stats["failed"])
    assert outbox == Counter(
        {"order.confirmed": orders["PAID"], "refund.required": orders["REFUND_REQUIRED"]}
    )
    assert orders["PENDING_PAYMENT"] == 0
    # The run was as unhappy as promised.
    assert min(len(stats["failed"]), stats["duplicated_webhooks"], stats["delayed_webhooks"]) > 0
    assert orders["FAILED"] > 0
    assert orders["PAID"] > 0
