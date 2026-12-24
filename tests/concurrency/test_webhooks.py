"""Webhooks that overlap with each other and with everything else that can end a hold."""

import asyncio
import uuid

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import SaleStatus
from app.services.checkout import start_checkout
from app.services.payments import webhooks
from app.services.payments.base import PaymentEvent
from app.services.payments.webhooks import apply_event
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import Conflict, InventoryStrategy, ReserveCommand, ReserveResult
from tests.concurrency.helpers import (
    Sessions,
    attempt,
    hold,
    make_overdue,
    release,
    report_for,
    sale_status,
    wait_until_blocked,
)
from tests.concurrency.strategies import ALL_CORRECT, DB_STRATEGIES, StrategyBuilder
from tests.conftest import SaleFactory
from tests.payments import FakeProvider, OrderState, captured, order_state

CONFIRMED = OrderState("PAID", "CONFIRMED", ["CAPTURED"], ["order.confirmed"], [])


async def ordered(
    sessions: Sessions, strategy: InventoryStrategy, sale_id: uuid.UUID
) -> tuple[uuid.UUID, str]:
    hold_id = await hold(sessions, strategy, sale_id, "a")
    async with sessions() as session:
        started = await start_checkout(
            session,
            strategy,
            FakeProvider(),
            reservation_id=hold_id,
            customer_id="a",
            idempotency_key=str(uuid.uuid4()),
        )
    return hold_id, started.checkout.provider_order_id


async def deliver(sessions: Sessions, strategy: InventoryStrategy, event: PaymentEvent) -> None:
    async with sessions() as session:
        await apply_event(session, strategy, "mock", event)


async def assert_ok(sessions: Sessions, sale_id: uuid.UUID, available: int, sold: int) -> None:
    report = await report_for(sessions, sale_id)
    assert report.ok, report.checks
    assert (report.snapshot.available, report.snapshot.held) == (available, 0)
    assert report.snapshot.sold == sold


@pytest.mark.parametrize("build", ALL_CORRECT)
@pytest.mark.parametrize("new_event_ids", [False, True])
async def test_same_payment_delivered_many_times_at_once(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder, new_event_ids: bool
) -> None:
    sale_id = await make_sale(units=3)
    strategy = build()
    _, order = await ordered(sessionmaker, strategy, sale_id)
    payment, event = f"pay_{sale_id}", f"evt_{sale_id}"
    await asyncio.gather(
        *(
            deliver(
                sessionmaker,
                strategy,
                captured(order, payment, "" if new_event_ids else event),
            )
            for _ in range(6)
        )
    )
    assert await order_state(sessionmaker, order) == CONFIRMED
    await assert_ok(sessionmaker, sale_id, available=2, sold=1)


@pytest.mark.parametrize("build", ALL_CORRECT)
@pytest.mark.parametrize("late", [False, True])
async def test_two_payments_of_one_order_at_once(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder, late: bool
) -> None:
    sale_id = await make_sale(units=3, per_customer_limit=3)
    strategy = build()
    _, order = await ordered(sessionmaker, strategy, sale_id)
    if late:
        await make_overdue(sessionmaker, sale_id=sale_id)
    await asyncio.gather(
        *(deliver(sessionmaker, strategy, captured(order)) for _ in range(2)),
    )
    state = await order_state(sessionmaker, order)
    assert (state.order, state.payments) == ("PAID", ["CAPTURED", "REFUND_REQUIRED"])
    assert state.reasons == ["order_already_settled"]
    await assert_ok(sessionmaker, sale_id, available=2, sold=1)


@pytest.mark.parametrize("build", DB_STRATEGIES)
@pytest.mark.parametrize("ended_by", ["release", "expiry"])
async def test_hold_ends_while_the_payment_waits_for_it(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder, ended_by: str
) -> None:
    """The payment takes the units again, although it started before they were back."""
    sale_id = await make_sale(units=1)
    strategy = build()
    hold_id, order = await ordered(sessionmaker, strategy, sale_id)
    if ended_by == "expiry":
        await make_overdue(sessionmaker, sale_id=sale_id)
    async with sessionmaker() as session, session.begin():
        if ended_by == "expiry":
            assert await strategy.expire_due(session, sale_id, 10) == 1
        else:
            assert await strategy.release(session, hold_id)
        paying = asyncio.create_task(deliver(sessionmaker, strategy, captured(order)))
        await wait_until_blocked(sessionmaker)
    await asyncio.wait_for(paying, timeout=5)
    assert await order_state(sessionmaker, order) == CONFIRMED
    await assert_ok(sessionmaker, sale_id, available=0, sold=1)
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.SOLD_OUT


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_payment_and_release_at_once_never_lose_the_money(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    for _ in range(5):
        sale_id = await make_sale(units=1)
        strategy = build()
        hold_id, order = await ordered(sessionmaker, strategy, sale_id)
        results = await asyncio.gather(
            deliver(sessionmaker, strategy, captured(order)),
            release(sessionmaker, strategy, hold_id, "a"),
            return_exceptions=True,
        )
        assert results[0] is None, results
        assert results[1] is None or (
            isinstance(results[1], AppError) and results[1].code == "RESERVATION_NOT_RELEASABLE"
        )
        assert await order_state(sessionmaker, order) == CONFIRMED
        await assert_ok(sessionmaker, sale_id, available=0, sold=1)


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_late_payment_competes_with_a_new_buyer_for_the_last_unit(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    for _ in range(5):
        sale_id = await make_sale(units=1)
        strategy = build()
        hold_id, order = await ordered(sessionmaker, strategy, sale_id)
        await release(sessionmaker, strategy, hold_id, "a")
        _, bob = await asyncio.gather(
            deliver(sessionmaker, strategy, captured(order)),
            attempt(sessionmaker, strategy, sale_id, "b"),
        )
        state = await order_state(sessionmaker, order)
        if bob == "RESERVED":
            assert (state.order, state.reasons) == ("REFUND_REQUIRED", ["sold_out"])
        else:
            assert state == CONFIRMED
        report = await report_for(sessionmaker, sale_id)
        assert report.ok, report.checks
        assert report.snapshot.available == 0


async def test_contention_is_not_a_reason_to_refund(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    class Contended(AtomicStrategy):
        async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
            return Conflict()

    sale_id = await make_sale(units=1)
    strategy = AtomicStrategy()
    _, order = await ordered(sessionmaker, strategy, sale_id)
    await make_overdue(sessionmaker, sale_id=sale_id)
    event = captured(order)
    with pytest.raises(AppError) as failure:
        await deliver(sessionmaker, Contended(), event)
    assert failure.value.status == 503  # so the provider sends it again
    await deliver(sessionmaker, strategy, event)
    assert await order_state(sessionmaker, order) == CONFIRMED


async def test_crash_before_the_commit_leaves_nothing_behind(
    sessionmaker: Sessions, make_sale: SaleFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The provider sends the event again, and it must not look handled."""
    sale_id = await make_sale(units=1)
    strategy = AtomicStrategy()
    _, order = await ordered(sessionmaker, strategy, sale_id)
    event = captured(order)

    async def crash(*_: object, **__: object) -> None:
        raise RuntimeError("crash")

    with monkeypatch.context() as patched:
        patched.setattr(webhooks, "add_order_event", crash)
        with pytest.raises(RuntimeError, match="crash"):
            await deliver(sessionmaker, strategy, event)
    before = OrderState("PENDING_PAYMENT", "HELD", [], [], [])
    assert await order_state(sessionmaker, order) == before
    await deliver(sessionmaker, strategy, event)
    assert await order_state(sessionmaker, order) == CONFIRMED
    await assert_ok(sessionmaker, sale_id, available=0, sold=1)
