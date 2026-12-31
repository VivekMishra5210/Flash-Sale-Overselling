"""Paying when Redis owns the stock: two stores, and a crash between them."""

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from redis.asyncio import Redis
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings
from app.core.errors import AppError
from app.db.models import Order, Reservation, Sale
from app.schemas.admin import InvariantsResponse
from app.services import orders, outbox
from app.services.checkout import start_checkout
from app.services.payments import webhooks
from app.services.stream import persist_next
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import StockUnavailable
from app.strategies.redis_lua import RedisLuaStrategy
from app.strategies.redis_stock import EventStream
from tests.concurrency.helpers import Sessions, report_for
from tests.conftest import ADMIN_TOKEN, ClientFactory, SaleFactory
from tests.integration.test_redis_lua import state, warm
from tests.payments import FakeProvider, OrderState, captured, order_state, send_webhook

CONFIRMED = OrderState("PAID", "CONFIRMED", ["CAPTURED"], ["order.confirmed"], [])


@dataclass
class Shop:
    """The API with redis_lua, and what the workers would do, one step at a time."""

    client: httpx.AsyncClient
    sessions: Sessions
    strategy: RedisLuaStrategy
    redis: Redis
    make_sale: SaleFactory
    provider: FakeProvider

    async def sale(self, units: int = 1, per_customer_limit: int = 1) -> uuid.UUID:
        sale_id = await self.make_sale(units=units, per_customer_limit=per_customer_limit)
        await warm(self.sessions, self.strategy, sale_id)
        return sale_id

    async def hold(self, sale_id: uuid.UUID, customer: str = "a") -> str:
        response = await self.client.post(
            f"/v1/sales/{sale_id}/reservations",
            json={"quantity": 1},
            headers={"X-Customer-Id": customer, "Idempotency-Key": str(uuid.uuid4())},
        )
        assert response.status_code == 201, response.text
        return str(response.json()["id"])

    async def checkout(self, hold_id: str, customer: str = "a") -> httpx.Response:
        return await self.client.post(
            f"/v1/reservations/{hold_id}/checkout",
            headers={"X-Customer-Id": customer, "Idempotency-Key": str(uuid.uuid4())},
        )

    async def order(self, sale_id: uuid.UUID, customer: str = "a") -> tuple[str, str]:
        """(hold id, provider order id)"""
        hold_id = await self.hold(sale_id, customer)
        started = await self.checkout(hold_id, customer)
        assert started.status_code == 201, started.text
        return hold_id, started.json()["provider_order_id"]

    async def let_hold_run_out(self, hold_id: str, *, in_redis: bool = True) -> None:
        """Move the deadline into the past, in Postgres and, unless told otherwise, in Redis."""
        if in_redis:
            hold = await self.strategy._stock.find(uuid.UUID(hold_id))
            assert hold is not None
            await self.redis.hset(f"fg:reservation:{hold_id}", "expires_at_ms", "1000")
            for key in ("holds", f"customer:{hold.customer_id}"):
                await self.redis.zadd(f"fg:{hold.epoch}:{key}", {hold_id: 1000}, xx=True)
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(Reservation)
                .where(Reservation.id == uuid.UUID(hold_id))
                .values(expires_at=func.now() - timedelta(minutes=1))
            )

    async def run_workers(self, sale_id: uuid.UUID) -> None:
        async with self.sessions() as session, session.begin():
            await self.strategy.expire_due(session, sale_id, 100)
        async with self.sessions() as session:
            while await persist_next(session, EventStream(self.redis), 100):
                pass
        async with self.sessions() as session, session.begin():
            await orders.fail_unpaid_orders(session, self.strategy, 100)

    async def end_sale(self, sale_id: uuid.UUID) -> None:
        async with self.sessions() as session, session.begin():
            await session.execute(
                update(Sale).where(Sale.id == sale_id).values(status="ENDED", ends_at=func.now())
            )

    async def admin_report(self, sale_id: uuid.UUID) -> InvariantsResponse:
        response = await self.client.get(
            f"/admin/sales/{sale_id}/invariants", headers={"X-Admin-Token": ADMIN_TOKEN}
        )
        return InvariantsResponse.model_validate(response.json())

    async def assert_settled(self, sale_id: uuid.UUID, available: int, sold: int) -> None:
        """Both stores agree and every invariant holds."""
        await self.run_workers(sale_id)
        found = await state(self.sessions, self.strategy, sale_id)
        assert (found.available, found.held, found.sold) == (available, 0, sold)
        report = await report_for(self.sessions, sale_id)
        s = report.snapshot
        assert (s.available, s.held, s.sold) == (available, 0, sold)
        assert s.interrupted_payments == 0
        assert report.ok, report.checks


@pytest.fixture
async def shop(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    client_factory: ClientFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
) -> AsyncIterator[Shop]:
    chosen = settings.model_copy(update={"inventory_strategy": "redis_lua"})
    provider = FakeProvider()
    async with client_factory(chosen, provider) as client:
        yield Shop(client, sessionmaker, redis_lua, redis, make_sale, provider)


@pytest.fixture
def crash_before_commit(monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """The next webhook loses its database connection after its last statement, so Redis has sold
    the units and Postgres rolls everything back. Later webhooks work again."""
    real = outbox.add_order_event

    async def lose_connection(session: AsyncSession, **event: object) -> None:
        monkeypatch.setattr(webhooks, "add_order_event", real)
        await session.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))

    return lambda: monkeypatch.setattr(webhooks, "add_order_event", lose_connection)


async def test_journey_without_waiting_for_the_persister(shop: Shop) -> None:
    sale_id = await shop.sale(units=2)
    hold_id, order = await shop.order(sale_id)
    assert await send_webhook(shop.client, order) == 204
    assert await order_state(shop.sessions, order) == CONFIRMED
    report = await report_for(shop.sessions, sale_id)
    failed = {check.id for check in report.checks if check.status == "fail"}
    assert failed <= {"I1", "I2", "I6", "I7"}  # I3, I4 and I5 never have to wait
    await shop.assert_settled(sale_id, available=1, sold=1)
    refused = await shop.client.delete(
        f"/v1/reservations/{hold_id}", headers={"X-Customer-Id": "a"}
    )
    assert refused.json()["code"] == "RESERVATION_NOT_RELEASABLE"


@pytest.mark.parametrize("deadline_passes", [False, True])
async def test_an_interrupted_payment_is_finished_by_the_next_webhook(
    shop: Shop, crash_before_commit: Callable[[], None], deadline_passes: bool
) -> None:
    sale_id = await shop.sale()
    hold_id, order = await shop.order(sale_id)
    crash_before_commit()
    assert (
        await send_webhook(
            shop.client, order, payment_id=f"pay-{sale_id}", event_id=f"evt-{sale_id}"
        )
        >= 500
    )

    # Redis has sold the unit; Postgres knows nothing of the money.
    assert (await state(shop.sessions, shop.strategy, sale_id)).sold == 1
    assert await order_state(shop.sessions, order) == OrderState(
        "PENDING_PAYMENT", "HELD", [], [], []
    )
    if deadline_passes:
        await shop.let_hold_run_out(hold_id)
    for _ in range(2):
        await shop.run_workers(sale_id)
    assert (await order_state(shop.sessions, order)).order == "PENDING_PAYMENT"  # not closed
    report = await shop.admin_report(sale_id)
    assert (report.snapshot.interrupted_payments, report.runtime.resumed_payments) == (1, 0)
    assert {check.id for check in report.checks if check.status == "fail"} == {"I2"}
    released = await shop.client.delete(
        f"/v1/reservations/{hold_id}", headers={"X-Customer-Id": "a"}
    )
    assert released.json()["code"] == "RESERVATION_NOT_RELEASABLE"

    # The provider sends the very same event again, and once more after that.
    for _ in range(2):
        assert (
            await send_webhook(
                shop.client, order, payment_id=f"pay-{sale_id}", event_id=f"evt-{sale_id}"
            )
            == 204
        )
    assert await order_state(shop.sessions, order) == CONFIRMED
    report = await shop.admin_report(sale_id)
    assert (report.snapshot.interrupted_payments, report.runtime.resumed_payments) == (0, 1)
    await shop.assert_settled(sale_id, available=0, sold=1)


async def test_another_payment_may_finish_the_interrupted_one(
    shop: Shop, crash_before_commit: Callable[[], None]
) -> None:
    """The buyer paid twice. One payment gets the unit, the other one is refunded."""
    sale_id = await shop.sale(units=2)
    _, order = await shop.order(sale_id)
    crash_before_commit()
    assert await send_webhook(shop.client, order, payment_id=f"first-{sale_id}") >= 500
    assert await send_webhook(shop.client, order, payment_id=f"second-{sale_id}") == 204
    assert await send_webhook(shop.client, order, payment_id=f"first-{sale_id}") == 204
    assert await order_state(shop.sessions, order) == OrderState(
        "PAID",
        "CONFIRMED",
        ["CAPTURED", "REFUND_REQUIRED"],
        ["order.confirmed", "refund.required"],
        ["order_already_settled"],
    )
    await shop.assert_settled(sale_id, available=1, sold=1)


@pytest.mark.parametrize("sale_ends", [False, True])
async def test_an_interrupted_late_payment_keeps_its_unit(
    shop: Shop, crash_before_commit: Callable[[], None], sale_ends: bool
) -> None:
    """The hold expired, and the late payment took a new unit in Redis. Its order looks unpaid in
    every way Postgres can see: only Redis knows better. The end of the sale changes nothing."""
    sale_id = await shop.sale(units=2)
    hold_id, order = await shop.order(sale_id)
    await shop.let_hold_run_out(hold_id)
    crash_before_commit()
    assert await send_webhook(shop.client, order, payment_id=f"pay-{sale_id}") >= 500
    await shop.run_workers(sale_id)
    assert (await state(shop.sessions, shop.strategy, sale_id)).sold == 1
    # A worker that runs another strategy cannot ask Redis, so it must not close the order either.
    async with shop.sessions() as session, session.begin():
        assert await orders.fail_unpaid_orders(session, AtomicStrategy(), 100) == 0
    before = await order_state(shop.sessions, order)
    assert (before.order, before.reservation) == ("PENDING_PAYMENT", "EXPIRED")
    if sale_ends:
        await shop.end_sale(sale_id)
    assert await send_webhook(shop.client, order, payment_id=f"pay-{sale_id}") == 204
    assert await order_state(shop.sessions, order) == CONFIRMED
    await shop.assert_settled(sale_id, available=1, sold=1)


async def test_late_payments_take_a_free_unit_or_are_refunded(shop: Shop) -> None:
    sale_id = await shop.sale(units=1)
    hold_id, order = await shop.order(sale_id, "a")
    await shop.let_hold_run_out(hold_id)
    # The expiry worker has not run. The unit looks taken only because of this very hold.
    assert await send_webhook(shop.client, order) == 204
    assert await order_state(shop.sessions, order) == CONFIRMED
    await shop.assert_settled(sale_id, available=0, sold=1)

    for reason in ("sold_out", "sale_over"):
        sale_id = await shop.sale(units=1)
        hold_id, order = await shop.order(sale_id, "a")
        await shop.let_hold_run_out(hold_id)
        await shop.run_workers(sale_id)
        assert (await order_state(shop.sessions, order)).order == "FAILED"
        if reason == "sold_out":
            other = await shop.order(sale_id, "b")
            assert await send_webhook(shop.client, other[1]) == 204
        else:
            await shop.end_sale(sale_id)
        assert await send_webhook(shop.client, order) == 204
        assert await order_state(shop.sessions, order) == OrderState(
            "REFUND_REQUIRED", "EXPIRED", ["REFUND_REQUIRED"], ["refund.required"], [reason]
        )
        sold = int(reason == "sold_out")
        await shop.assert_settled(sale_id, available=1 - sold, sold=sold)


async def test_payment_and_expiry_of_one_hold_have_one_winner(shop: Shop) -> None:
    """If the clock of the machine jumps, all payments may land on one side of the deadlines. Such a
    round is checked like any other, but shows nothing about the race, so another one follows."""
    for _ in range(5):
        in_time = await pay_around_the_deadline(shop)
        if 0 < in_time < 30:
            return
    pytest.fail("payments and deadlines never overlapped")


async def pay_around_the_deadline(shop: Shop) -> int:
    """Many holds, paid while the expiry worker keeps trying; every deadline passes meanwhile.
    Returns how many payments were in time."""
    sale_id = await shop.sale(units=30, per_customer_limit=30)
    async with shop.sessions() as session, session.begin():
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == sale_id))
    await shop.redis.hset(f"fg:{epoch}:sale", "hold_ttl_ms", "4000")
    placed = await asyncio.gather(*(shop.order(sale_id, f"c{i}") for i in range(30)))
    paying = True

    async def expire() -> None:
        while paying:
            await shop.run_workers(sale_id)

    async with shop.sessions() as session:
        deadlines = {
            str(row.id): row.expires_at
            for row in await session.execute(
                select(Reservation.id, Reservation.expires_at).where(Reservation.sale_id == sale_id)
            )
        }

    async def pay(number: int, hold_id: str, order: str) -> int:
        """From 0.75 s before this hold's deadline to 0.7 s after it."""
        left = (deadlines[hold_id] - datetime.now(UTC)).total_seconds()
        await asyncio.sleep(max(0, left + (number - 15) * 0.05))
        return await send_webhook(shop.client, order)

    expiry = asyncio.create_task(expire())
    answers = await asyncio.gather(*(pay(i, *order) for i, order in enumerate(placed)))
    paying = False
    await expiry
    assert set(answers) == {204}
    # In time or late: there are enough units, so everyone gets one, and nobody gets two.
    for _, order in placed:
        assert await order_state(shop.sessions, order) == CONFIRMED
    async with shop.sessions() as session:
        kept = await session.scalar(
            select(func.count())
            .select_from(Order)
            .where(
                Order.sale_id == sale_id,
                Order.reservation_id.in_([uuid.UUID(hold_id) for hold_id, _ in placed]),
            )
        )
    assert kept is not None
    await shop.assert_settled(sale_id, available=0, sold=30)
    return kept


async def test_a_webhook_while_redis_is_down_is_not_accepted(
    shop: Shop, client_factory: ClientFactory, settings: Settings
) -> None:
    sale_id = await shop.sale()
    _, order = await shop.order(sale_id)
    down = settings.model_copy(
        update={"inventory_strategy": "redis_lua", "redis_url": "redis://127.0.0.1:1/0"}
    )
    async with client_factory(down, FakeProvider()) as client:
        assert (
            await send_webhook(
                client, order, payment_id=f"pay-{sale_id}", event_id=f"evt-{sale_id}"
            )
            == 503
        )
    assert (await order_state(shop.sessions, order)).payments == []
    assert (
        await send_webhook(
            shop.client, order, payment_id=f"pay-{sale_id}", event_id=f"evt-{sale_id}"
        )
        == 204
    )
    assert await order_state(shop.sessions, order) == CONFIRMED


async def test_the_wrong_strategy_neither_confirms_nor_refunds(shop: Shop) -> None:
    sale_id = await shop.sale()
    _, order = await shop.order(sale_id)
    async with shop.sessions() as session:
        with pytest.raises(StockUnavailable):
            await webhooks.apply_event(session, AtomicStrategy(), "mock", captured(order))
    assert await order_state(shop.sessions, order) == OrderState(
        "PENDING_PAYMENT", "HELD", [], [], []
    )


async def test_checkout_sees_how_the_hold_ended_in_redis(shop: Shop) -> None:
    """Postgres has not heard of any of this yet."""
    sale_id = await shop.sale(units=5, per_customer_limit=5)
    released = await shop.hold(sale_id)
    first = await shop.checkout(released)
    assert first.status_code == 201
    done = await shop.client.delete(f"/v1/reservations/{released}", headers={"X-Customer-Id": "a"})
    assert done.status_code == 204
    again = await shop.checkout(released)
    assert (again.status_code, again.json()["code"]) == (410, "HOLD_RELEASED")
    for stranger in (
        await shop.checkout(released, customer="b"),
        await shop.checkout(str(uuid.uuid4())),
    ):
        assert (stranger.status_code, stranger.json()["code"]) == (404, "RESERVATION_NOT_FOUND")


async def test_a_hold_that_ends_during_the_provider_call_is_not_offered_for_payment(
    shop: Shop,
) -> None:
    """Redis knows at once. The row in Postgres, copied before the call, still says HELD."""
    hold_id = uuid.UUID(await shop.hold(await shop.sale()))
    provider = FakeProvider()

    async def release() -> None:
        async with shop.sessions() as session:
            assert await shop.strategy.release(session, hold_id)

    provider.during = release
    async with shop.sessions() as session:
        with pytest.raises(AppError) as refused:
            await start_checkout(
                session,
                shop.strategy,
                provider,
                reservation_id=hold_id,
                customer_id="a",
                idempotency_key="k",
            )
    assert refused.value.code == "HOLD_RELEASED"


async def test_a_payment_is_not_refunded_because_redis_lost_the_hold(shop: Shop) -> None:
    """`Redis does not know this hold` is not `the hold has ended`. The buyer paid in time; the
    webhook comes after the end of the sale, and Redis has lost its data in between."""
    sale_id = await shop.sale()
    _, order = await shop.order(sale_id)
    await shop.redis.flushdb()
    await shop.end_sale(sale_id)
    assert await send_webhook(shop.client, order) == 503
    assert await order_state(shop.sessions, order) == OrderState(
        "PENDING_PAYMENT", "HELD", [], [], []
    )


async def test_checkout_of_a_hold_that_only_its_key_remembers_is_a_503(shop: Shop) -> None:
    """The buyer has a 201, but Redis lost the hold before the persister saw it."""
    hold_id = await shop.hold(await shop.sale())
    await shop.redis.flushdb()
    answer = await shop.checkout(hold_id)
    assert (answer.status_code, answer.json()["code"]) == (503, "STOCK_UNAVAILABLE")
    released = await shop.client.delete(
        f"/v1/reservations/{hold_id}", headers={"X-Customer-Id": "a"}
    )
    assert (released.status_code, released.json()["code"]) == (503, "STOCK_UNAVAILABLE")
