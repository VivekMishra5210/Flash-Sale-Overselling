"""Webhooks that never come: the provider is asked, and what it says counts like a webhook."""

import asyncio
import uuid
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any

import httpx
import pytest
from sqlalchemy import func, select, text, update

from app.config import Settings
from app.db.models import Order, OutboxEvent, Payment, Sale
from app.services.checkout import start_checkout
from app.services.orders import fail_unpaid_orders
from app.services.payments.mock import MockProvider
from app.services.payments.polling import GIVE_UP_AFTER, ask_about_unpaid_orders
from app.services.payments.webhooks import apply_event
from app.services.stream import persist_next
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import InventoryStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from mock_payment.main import MockSettings
from tests.concurrency.helpers import Sessions, hold, report_for
from tests.conftest import SaleFactory
from tests.integration.test_redis_lua import warm
from tests.payments import (
    FakeProvider,
    OrderState,
    captured,
    order_state,
    shop_and_provider,
)

CHECK_AFTER = timedelta(seconds=60)


@dataclass
class World:
    sessions: Sessions
    strategy: InventoryStrategy
    provider: Any
    make_sale: SaleFactory

    async def order(self, sale_id: uuid.UUID, customer: str = "a") -> str:
        hold_id = await hold(self.sessions, self.strategy, sale_id, customer)
        async with self.sessions() as session:
            started = await start_checkout(
                session,
                self.strategy,
                self.provider,
                reservation_id=hold_id,
                customer_id=customer,
                idempotency_key="c",
            )
        return str(started.checkout.provider_order_id)

    async def sale(self, units: int = 1) -> uuid.UUID:
        sale_id = await self.make_sale(units=units)
        if self.strategy.in_redis:
            await warm(self.sessions, self.strategy, sale_id)
        return sale_id

    async def end_hold(self, order: str) -> None:
        """Release it, let the workers follow, and close the order."""
        async with self.sessions() as session, session.begin():
            hold_id = await session.scalar(
                select(Order.reservation_id).where(Order.provider_order_id == order)
            )
            assert hold_id is not None
            assert await self.strategy.release(session, hold_id)
            await self.strategy.persist_hold(session, hold_id)
        if isinstance(self.strategy, RedisLuaStrategy):
            async with self.sessions() as session:
                while await persist_next(session, self.strategy.stream, 100):
                    pass
        async with self.sessions() as session, session.begin():
            await fail_unpaid_orders(session, self.strategy, 100)

    async def age(self, order: str, age: timedelta, checked: timedelta | None = None) -> None:
        """Make the order this old, last asked about `checked` ago."""
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(Order)
                .where(Order.provider_order_id == order)
                .values(
                    created_at=func.now() - age,
                    provider_checked_at=None if checked is None else func.now() - checked,
                )
            )

    async def ask(self) -> int:
        async with self.sessions() as session:
            return await ask_about_unpaid_orders(
                session, self.strategy, self.provider, check_after=CHECK_AFTER
            )

    async def review(self, order: str) -> str | None:
        async with self.sessions() as session:
            return await session.scalar(
                select(Order.review_reason).where(Order.provider_order_id == order)
            )


@pytest.fixture(autouse=True)
async def no_orders_of_other_tests(sessionmaker: Sessions) -> None:
    """They become due a minute after they were made, in the middle of a test here."""
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Order).values(review_reason="no_payment_found"))


@pytest.fixture(params=["atomic", "redis_lua"])
def world(
    request: pytest.FixtureRequest,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
) -> World:
    strategy = redis_lua if request.param == "redis_lua" else AtomicStrategy()
    return World(sessionmaker, strategy, FakeProvider(), make_sale)


@pytest.mark.parametrize("unit_is_free", [True, False])
async def test_money_whose_webhook_never_came_is_found(world: World, unit_is_free: bool) -> None:
    sale_id = await world.sale()
    order = await world.order(sale_id)
    await world.end_hold(order)
    assert (await order_state(world.sessions, order)).order == "FAILED"
    if not unit_is_free:
        await hold(world.sessions, world.strategy, sale_id, "b")
    world.provider.paid[order] = [captured(order)]
    await world.age(order, timedelta(minutes=2))
    assert await world.ask() == 1
    if unit_is_free:
        expected = OrderState("PAID", "CONFIRMED", ["CAPTURED"], ["order.confirmed"], [])
    else:
        expected = OrderState(
            "REFUND_REQUIRED", "RELEASED", ["REFUND_REQUIRED"], ["refund.required"], ["sold_out"]
        )
    assert await order_state(world.sessions, order) == expected
    await world.age(order, timedelta(hours=1))
    assert await world.ask() == 0  # settled


async def test_the_amount_is_checked_as_for_a_webhook(world: World) -> None:
    order = await world.order(await world.sale())
    await world.end_hold(order)
    world.provider.paid[order] = [replace(captured(order), amount_paise=1)]
    await world.age(order, timedelta(minutes=2))
    await world.ask()
    found = await order_state(world.sessions, order)
    assert (found.order, found.reasons) == ("REFUND_REQUIRED", ["amount_or_currency_mismatch"])


async def test_answer_and_webhooks_at_the_same_time_count_once(world: World) -> None:
    sale_id = await world.sale(units=8)
    orders = [await world.order(sale_id, f"c{i}") for i in range(8)]
    payments = {}
    for order in orders:
        await world.end_hold(order)
        payments[order] = captured(order)
        world.provider.paid[order] = [replace(payments[order], event_id="asked:" + order)]
        await world.age(order, timedelta(minutes=2))

    async def webhook(order: str) -> None:
        async with world.sessions() as session:
            await apply_event(session, world.strategy, "mock", payments[order])

    await asyncio.gather(world.ask(), world.ask(), *(webhook(order) for order in orders))
    for order in orders:
        assert await order_state(world.sessions, order) == OrderState(
            "PAID", "CONFIRMED", ["CAPTURED"], ["order.confirmed"], []
        )
    async with world.sessions() as session:
        for order_id in (Payment.order_id, OutboxEvent.aggregate_id):
            count = select(func.count()).where(Order.id == order_id, Order.sale_id == sale_id)
            assert await session.scalar(count) == 8


async def test_no_transaction_is_open_during_the_question(world: World) -> None:
    order = await world.order(await world.sale())
    await world.end_hold(order)
    await world.age(order, timedelta(minutes=2))
    seen: list[int | None] = []

    async def look() -> None:
        async with world.sessions() as session:
            seen.append(
                await session.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity WHERE xact_start IS NOT NULL "
                        "AND datname = current_database() AND pid <> pg_backend_pid()"
                    )
                )
            )

    world.provider.during = look
    assert await world.ask() == 1
    assert seen == [0]


@pytest.mark.parametrize(
    ("age_min", "checked_min", "due"),
    [
        (0.5, None, False),  # its webhook is probably on the way
        (1.5, None, True),
        (3, 1.5, True),  # first asked at 1.5 minutes: again at 3
        (2.9, 1.4, False),
        (60, 25, False),  # at 35 minutes: again at 70
        (71, 36, True),
        (60 * 24, 60 * 5.9, False),  # never more than 6 hours
        (60 * 24, 60 * 6.1, True),
    ],
)
async def test_the_pauses_grow(
    world: World, age_min: float, checked_min: float | None, due: bool
) -> None:
    order = await world.order(await world.sale())
    await world.end_hold(order)
    checked = None if checked_min is None else timedelta(minutes=checked_min)
    await world.age(order, timedelta(minutes=age_min), checked)
    assert await world.ask() == due
    assert await world.ask() == 0  # noted: nobody asks again at once


async def test_a_buyer_who_can_still_pay_is_not_asked_about(world: World) -> None:
    order = await world.order(await world.sale())
    await world.age(order, timedelta(minutes=2))
    assert await world.ask() == 0


async def test_several_reconcilers_share_the_questions(world: World) -> None:
    sale_id = await world.sale(units=25)
    for i in range(25):
        order = await world.order(sale_id, f"c{i}")
        await world.end_hold(order)
        await world.age(order, timedelta(minutes=2))
    busy = most = 0

    async def slow() -> None:
        nonlocal busy, most
        busy += 1
        most = max(most, busy)
        await asyncio.sleep(0.05)
        busy -= 1

    world.provider.during = slow
    assert sum(await asyncio.gather(*(world.ask() for _ in range(4)))) == 25
    assert len(set(world.provider.asked)) == len(world.provider.asked) == 25
    assert 1 < most <= 40  # each asks several at once, and at most 10


async def test_a_silent_provider_is_asked_again_later(world: World) -> None:
    order = await world.order(await world.sale())
    await world.end_hold(order)
    await world.age(order, timedelta(minutes=2))
    world.provider.failing = True
    assert await world.ask() == 1
    assert (await order_state(world.sessions, order)).order == "FAILED"
    assert await world.review(order) is None
    world.provider.failing = False
    world.provider.paid[order] = [captured(order)]
    await world.age(order, timedelta(minutes=5), timedelta(minutes=3))
    assert await world.ask() == 1
    assert (await order_state(world.sessions, order)).order == "PAID"


@pytest.mark.parametrize("reason", ["provider_silent", "no_payment_found", "sold_without_payment"])
async def test_after_48_hours_a_person_decides(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy, reason: str
) -> None:
    world = World(sessionmaker, redis_lua, FakeProvider(), make_sale)
    sale_id = await world.sale()
    order = await world.order(sale_id)
    if reason == "sold_without_payment":  # a webhook was accepted by Redis, but not by Postgres
        async with sessionmaker() as session:
            hold_id = await session.scalar(
                select(Order.reservation_id).where(Order.provider_order_id == order)
            )
            assert hold_id is not None
            await redis_lua.commit_sale(session, hold_id)
            await session.rollback()
            while await persist_next(session, redis_lua.stream, 100):
                pass
    else:
        await world.end_hold(order)
    world.provider.failing = reason == "provider_silent"

    await world.age(order, GIVE_UP_AFTER - timedelta(hours=1))
    assert await world.ask() == 1
    assert await world.review(order) is None
    await world.age(order, GIVE_UP_AFTER + timedelta(hours=1), timedelta(hours=7))
    assert await world.ask() == 1
    assert await world.review(order) == reason
    await world.age(order, GIVE_UP_AFTER + timedelta(days=3))
    assert await world.ask() == 0

    if reason == "sold_without_payment":  # its unit does not go back on sale
        stock = (await report_for(sessionmaker, sale_id)).snapshot
        assert (stock.available, stock.held, stock.sold) == (0, 0, 1)
    # Money that still turns up settles the order, and nobody has to look at it any more.
    async with sessionmaker() as session:
        await apply_event(session, redis_lua, "mock", captured(order))
    assert (await order_state(sessionmaker, order)).order == "PAID"
    assert await world.review(order) is None


async def test_found_money_waits_while_the_stock_is_paused(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    """Even after 48 hours: the order must not be given up, because the money is there."""
    world = World(sessionmaker, redis_lua, FakeProvider(), make_sale)
    sale_id = await world.sale()
    order = await world.order(sale_id)
    await world.end_hold(order)
    world.provider.paid[order] = [captured(order)]
    await world.age(order, GIVE_UP_AFTER * 2)
    for paused_at in (func.now(), None):
        async with sessionmaker() as session, session.begin():
            await session.execute(
                update(Sale).where(Sale.id == sale_id).values(stock_paused_at=paused_at)
            )
        assert await world.ask() == 1
        paid = paused_at is None
        assert (await order_state(sessionmaker, order)).order == ("PAID" if paid else "FAILED")
        assert await world.review(order) is None
        await world.age(order, GIVE_UP_AFTER * 2, timedelta(hours=7))


async def test_another_strategys_sales_are_left_to_its_reconciler(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    world = World(sessionmaker, redis_lua, FakeProvider(), make_sale)
    order = await world.order(await world.sale())
    await world.end_hold(order)
    await world.age(order, timedelta(minutes=2))
    world.strategy = AtomicStrategy()
    assert await world.ask() == 0


async def test_with_the_mock_service_that_loses_every_webhook(
    settings: Settings, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    async with shop_and_provider(settings, MockSettings(lose_rate=1)) as (_, payer):
        client = httpx.AsyncClient(transport=payer._transport, base_url="http://provider")
        world = World(sessionmaker, AtomicStrategy(), FakeProvider(), make_sale)
        world.provider = MockProvider(client, 5, "")
        order = await world.order(await world.sale())
        assert (await payer.post(f"/orders/{order}/pay")).json()["status"] == "captured"
        assert (await payer.get("/stats")).json()["lost_webhooks"] == 1
        await world.end_hold(order)
        await world.age(order, timedelta(minutes=2))
        assert await world.ask() == 1
        assert (await order_state(sessionmaker, order)).order == "PAID"
