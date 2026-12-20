"""What happens to an optimistic buyer who loses the race."""

import asyncio

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.strategies import optimistic
from app.strategies.base import Conflict, ReserveCommand, Reserved
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.queries import customer_units
from tests.concurrency.helpers import (
    Sessions,
    attempt,
    command_for,
    report_for,
    wait_until_blocked,
)
from tests.conftest import SaleFactory


async def test_loser_does_not_block_others_while_it_backs_off(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    """Regression: an UPDATE that waited and then matched 0 rows keeps the row lock until its
    savepoint is rolled back. If the pause came first, buyer C below would time out."""
    sale_id = await make_sale(units=5)
    paused, resume = asyncio.Event(), asyncio.Event()

    async def pause(_: float) -> None:
        paused.set()
        await resume.wait()

    loser_strategy = OptimisticStrategy(max_attempts=3, backoff_ms=5, sleep=pause)
    other = OptimisticStrategy(max_attempts=1, backoff_ms=0)

    # A writes but does not commit yet. B has read the old version and waits for A's row lock.
    first = await command_for(sessionmaker, sale_id, "a")
    async with sessionmaker() as session, session.begin():
        assert await other.reserve(session, first) == Reserved()
        loser = asyncio.create_task(attempt(sessionmaker, loser_strategy, sale_id, "b"))
        await wait_until_blocked(sessionmaker)
    # A has committed, so B lost and is now in its pause, with its transaction still open.
    try:
        await asyncio.wait_for(paused.wait(), timeout=5)
        c = await asyncio.wait_for(attempt(sessionmaker, other, sale_id, "c"), timeout=3)
        assert c == "RESERVED"
        assert not loser.done()
    finally:
        resume.set()
        outcome = await asyncio.wait_for(loser, timeout=5)

    assert outcome == "RESERVED"  # the retry read the new version
    assert (loser_strategy.contention.conflicts, loser_strategy.contention.retries) == (1, 1)
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.reservations == 3


async def test_gives_up_after_the_last_attempt_and_changes_nothing(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=5)
    strategy = OptimisticStrategy(max_attempts=1, backoff_ms=0)
    first = await command_for(sessionmaker, sale_id, "a")
    second = await command_for(sessionmaker, sale_id, "b")

    async def lose_and_commit() -> None:
        async with sessionmaker() as session, session.begin():
            assert await strategy.reserve(session, second) == Conflict()

    async with sessionmaker() as session, session.begin():
        assert await strategy.reserve(session, first) == Reserved()
        loser = asyncio.create_task(lose_and_commit())
        await wait_until_blocked(sessionmaker)
    await asyncio.wait_for(loser, timeout=5)

    assert (strategy.contention.conflicts, strategy.contention.retries) == (1, 0)
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.reservations == 1


async def test_notices_a_purchase_by_the_same_customer_between_its_reads(
    sessionmaker: Sessions, make_sale: SaleFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression: with the limit read before `version`, the other purchase goes unnoticed."""
    sale_id = await make_sale(units=5, per_customer_limit=1)
    strategy = OptimisticStrategy(max_attempts=3, backoff_ms=0)
    other_outcomes: list[str] = []

    async def units_then_other_purchase(session: AsyncSession, command: ReserveCommand) -> int:
        units = await customer_units(session, command)
        monkeypatch.setattr(optimistic, "customer_units", customer_units)  # only the first time
        other_outcomes.append(await attempt(sessionmaker, strategy, sale_id, "a"))
        return units

    monkeypatch.setattr(optimistic, "customer_units", units_then_other_purchase)
    outcome = await attempt(sessionmaker, strategy, sale_id, "a")

    assert other_outcomes == ["RESERVED"]
    assert outcome == "CUSTOMER_LIMIT_REACHED"
    assert (await report_for(sessionmaker, sale_id)).ok
