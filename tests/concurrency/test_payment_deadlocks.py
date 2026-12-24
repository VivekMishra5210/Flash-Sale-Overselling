"""Payments, releases, expiry, unpaid-order cleanup and new buyers, all after the same rows."""

import asyncio
import random
import uuid

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.exc import DBAPIError

from app.core.errors import AppError
from app.db.models import Reservation, Sale
from app.services.orders import fail_unpaid_orders
from app.services.payments.base import PaymentEvent
from tests.concurrency.helpers import Sessions, expire, release, report_for
from tests.concurrency.strategies import DB_STRATEGIES, StrategyBuilder
from tests.concurrency.test_webhooks import deliver, ordered
from tests.conftest import SaleFactory
from tests.payments import captured, order_state


@pytest.mark.parametrize("build", DB_STRATEGIES)
async def test_no_deadlock_between_payments_and_everything_else(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    """The payment, the release and the expiry of one hold all happen around its deadline, and all
    holds of a sale share one inventory row."""
    sale_ids = [await make_sale(units=40, per_customer_limit=100) for _ in range(2)]
    strategy = build()
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id.in_(sale_ids)).values(hold_ttl_seconds=1))
    problems: list[str] = []
    provider_orders: list[str] = []
    buying = True

    async def at_the_deadline(hold_id: uuid.UUID, rng: random.Random) -> None:
        async with sessionmaker() as session:
            left = await session.scalar(
                select(
                    func.extract("epoch", Reservation.expires_at - func.clock_timestamp())
                ).where(Reservation.id == hold_id)
            )
        await asyncio.sleep(max(0.0, float(left or 0) + rng.uniform(-0.05, 0.03)))

    async def delivered(event: PaymentEvent) -> None:
        for _ in range(20):
            try:
                return await deliver(sessionmaker, strategy, event)
            except AppError as exc:  # too much contention: the provider sends it again
                assert exc.status == 503
        raise AssertionError("never accepted")

    async def buyer(number: int) -> None:
        rng = random.Random(number)
        for turn in range(4):
            try:
                hold_id, order = await ordered(sessionmaker, strategy, sale_ids[turn % 2])
            except AppError:
                await asyncio.sleep(rng.uniform(0, 0.2))  # sold out or a conflict
                continue
            provider_orders.append(order)
            await at_the_deadline(hold_id, rng)
            results = await asyncio.gather(
                delivered(captured(order)),
                delivered(captured(order)),
                release(sessionmaker, strategy, hold_id, "a"),
                return_exceptions=True,
            )
            problems.extend(
                repr(result)
                for result in results
                if isinstance(result, BaseException) and not isinstance(result, AppError)
            )

    async def cleaner() -> None:
        while buying:
            try:
                for sale_id in sale_ids:
                    await expire(sessionmaker, strategy, sale_id, limit=5)
                async with sessionmaker() as session, session.begin():
                    await fail_unpaid_orders(session, strategy, 5)
            except DBAPIError as exc:
                problems.append(repr(exc))
            await asyncio.sleep(0.005)

    cleaners = [asyncio.create_task(cleaner()) for _ in range(2)]
    await asyncio.gather(*(buyer(n) for n in range(25)))
    buying = False
    await asyncio.gather(*cleaners)

    assert problems == []
    states = [await order_state(sessionmaker, order) for order in provider_orders]
    assert "PAID" in {state.order for state in states} <= {"PAID", "REFUND_REQUIRED"}
    for state in states:  # two payments each: at most one is kept, the other goes back
        assert state.payments.count("CAPTURED") == (state.order == "PAID")
        assert len(state.payments) == 2
    for sale_id in sale_ids:
        report = await report_for(sessionmaker, sale_id)
        assert report.ok, report.checks
