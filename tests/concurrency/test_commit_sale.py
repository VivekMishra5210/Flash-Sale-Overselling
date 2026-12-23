"""Paying for a hold competes with everything else that can end it."""

import asyncio
import uuid

import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import InventoryLedger, Reservation, Sale, SaleStatus
from app.services.invariants import CheckStatus
from app.strategies import optimistic
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import InventoryStrategy, ReserveCommand, Reserved
from app.strategies.naive import NaiveStrategy
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.queries import customer_units
from tests.concurrency.helpers import (
    Sessions,
    attempt,
    command_for,
    expire,
    hold,
    make_overdue,
    report_for,
    sale_status,
    statuses,
    wait_until_blocked,
)
from tests.concurrency.strategies import ALL_CORRECT, DB_STRATEGIES, StrategyBuilder
from tests.conftest import SaleFactory

STOCK_CHECKS = ("I1", "I2", "I3", "I5", "I6")


async def commit(sessions: Sessions, strategy: InventoryStrategy, hold_id: uuid.UUID) -> bool:
    async with sessions() as session:
        sale_id = await session.scalar(select(Reservation.sale_id).where(Reservation.id == hold_id))
        assert sale_id is not None
        await session.rollback()
        async with strategy.guard(sale_id), session.begin():
            return await strategy.commit_sale(session, hold_id)


async def assert_stock(
    sessions: Sessions, sale_id: uuid.UUID, available: int, held: int, sold: int
) -> None:
    report = await report_for(sessions, sale_id)
    s = report.snapshot
    assert (s.available, s.held, s.sold) == (available, held, sold)
    assert {statuses(report)[check] for check in STOCK_CHECKS} == {CheckStatus.PASS}, report.checks


@pytest.mark.parametrize("build", [*ALL_CORRECT, pytest.param(NaiveStrategy, id="naive")])
async def test_payment_turns_held_units_into_sold_ones_once(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    sale_id = await make_sale(units=2)
    strategy = build()
    paid = await hold(sessionmaker, strategy, sale_id, "a")
    await hold(sessionmaker, strategy, sale_id, "b")
    assert sorted(
        await asyncio.gather(*(commit(sessionmaker, strategy, paid) for _ in range(4)))
    ) == [False, False, False, True]
    await assert_stock(sessionmaker, sale_id, available=0, held=1, sold=1)
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.SOLD_OUT
    # A paid hold can no longer end in any other way, and still counts towards the limit.
    await make_overdue(sessionmaker, sale_id=sale_id)
    assert await expire(sessionmaker, strategy, sale_id) == 1  # only b's
    assert await attempt(sessionmaker, strategy, sale_id, "a") == "CUSTOMER_LIMIT_REACHED"
    await assert_stock(sessionmaker, sale_id, available=1, held=0, sold=1)


@pytest.mark.parametrize("build", DB_STRATEGIES)
async def test_payment_and_expiry_of_one_hold_have_one_winner(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    """The payment's transaction starts before the deadline, the expiry after it: both qualify."""
    sale_id = await make_sale(units=1)
    strategy = build()
    hold_id = await hold(sessionmaker, strategy, sale_id, "a")
    async with sessionmaker() as paying, paying.begin():
        await paying.execute(select(func.now()))
        async with sessionmaker() as session, session.begin():
            await session.execute(
                update(Reservation).where(Reservation.id == hold_id).values(expires_at=func.now())
            )
        async with sessionmaker() as expiring, expiring.begin():
            assert await strategy.expire_due(expiring, sale_id, 10) == 1
            waiting = asyncio.create_task(strategy.commit_sale(paying, hold_id))
            await wait_until_blocked(sessionmaker)
        assert await asyncio.wait_for(waiting, timeout=5) is False
    await assert_stock(sessionmaker, sale_id, available=1, held=0, sold=0)


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_overdue_hold_is_not_sold_but_its_units_can_be_taken_again(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    """The late-payment sequence. The sale is sold out only because of this very hold, and the
    customer is at the limit only because of it."""
    sale_id = await make_sale(units=1, per_customer_limit=1)
    strategy = build()
    old = await hold(sessionmaker, strategy, sale_id, "a")
    async with sessionmaker() as session, session.begin():
        assert await strategy.expire_hold(session, old) is False  # still live
    await make_overdue(sessionmaker, sale_id=sale_id)
    assert await commit(sessionmaker, strategy, old) is False

    again = await command_for(sessionmaker, sale_id, "a")
    async with sessionmaker() as session, strategy.guard(sale_id), session.begin():
        assert await strategy.expire_hold(session, old) is True
        assert await strategy.reserve(session, again) == Reserved()
        assert await strategy.commit_sale(session, again.reservation_id) is True
    await assert_stock(sessionmaker, sale_id, available=0, held=0, sold=1)
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.SOLD_OUT
    async with sessionmaker() as session:
        events = await session.scalars(
            select(InventoryLedger.event_type)
            .where(InventoryLedger.sale_id == sale_id)
            .order_by(InventoryLedger.id)
        )
        assert list(events) == ["ADJUSTED", "RESERVED", "EXPIRED", "RESERVED", "SOLD"]


async def test_optimistic_reserve_notices_a_payment_after_its_read(
    sessionmaker: Sessions, make_sale: SaleFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Without `version + 1` in commit_sale, the reserve would write the old `held` back."""
    sale_id = await make_sale(units=5)
    strategy = OptimisticStrategy(max_attempts=3, backoff_ms=0)
    paid = await hold(sessionmaker, strategy, sale_id, "a")

    async def pay_after_the_read(session: AsyncSession, command: ReserveCommand) -> int:
        monkeypatch.setattr(optimistic, "customer_units", customer_units)  # only the first time
        assert await commit(sessionmaker, strategy, paid)
        return await customer_units(session, command)

    monkeypatch.setattr(optimistic, "customer_units", pay_after_the_read)
    assert await attempt(sessionmaker, strategy, sale_id, "b") == "RESERVED"
    await assert_stock(sessionmaker, sale_id, available=3, held=1, sold=1)


async def test_payment_after_the_sale_ended_leaves_it_ended(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1)
    strategy = AtomicStrategy()
    hold_id = await hold(sessionmaker, strategy, sale_id, "a")
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.id == sale_id).values(status=SaleStatus.ENDED)
        )
    assert await commit(sessionmaker, strategy, hold_id) is True
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.ENDED
