"""Evidence, not a failure: the naive strategy oversells when requests overlap, and only then."""

import asyncio
import uuid

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.errors import AppError
from app.services.invariants import CheckStatus, InvariantReport, check_sale
from app.services.reservations import create_reservation
from app.strategies.naive import NaiveStrategy
from tests.conftest import SaleFactory

Sessions = async_sessionmaker[AsyncSession]


async def attempt(
    sessions: Sessions, strategy: NaiveStrategy, sale_id: uuid.UUID, customer_id: str
) -> str:
    async with sessions() as session:  # its own session and connection per buyer
        try:
            await create_reservation(
                session, strategy, sale_id=sale_id, customer_id=customer_id, quantity=1
            )
        except AppError as exc:
            return exc.code
        return "RESERVED"


async def report_for(sessions: Sessions, sale_id: uuid.UUID) -> InvariantReport:
    async with sessions() as session:
        report = await check_sale(session, sale_id)
    assert report is not None
    return report


async def test_concurrent_requests_oversell(sessionmaker: Sessions, make_sale: SaleFactory) -> None:
    sale_id = await make_sale(units=1)
    # 20 buyers on 20 connections. The delay keeps the first from writing before others have read.
    strategy = NaiveStrategy(race_delay_ms=300)
    outcomes = await asyncio.gather(
        *(attempt(sessionmaker, strategy, sale_id, f"c{i}") for i in range(20))
    )

    report = await report_for(sessionmaker, sale_id)
    assert outcomes.count("RESERVED") > 1
    assert report.snapshot.oversold_units == outcomes.count("RESERVED") - 1
    # The inventory row on its own looks perfectly healthy.
    assert (report.snapshot.available, report.snapshot.held) == (0, 1)
    statuses = {check.id: check.status for check in report.checks}
    assert statuses["I1"] is CheckStatus.FAIL
    assert statuses["I2"] is CheckStatus.FAIL
    assert statuses["I3"] is CheckStatus.PASS
    assert not report.ok


async def test_concurrent_requests_break_customer_limit(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=100, per_customer_limit=1)
    strategy = NaiveStrategy(race_delay_ms=300)
    await asyncio.gather(
        *(attempt(sessionmaker, strategy, sale_id, "same-buyer") for _ in range(10))
    )
    report = await report_for(sessionmaker, sale_id)
    assert {c.id: c.status for c in report.checks}["I6"] is CheckStatus.FAIL


async def test_same_requests_one_at_a_time_do_not_oversell(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    """Control: identical code and load without overlap is correct, so concurrency is the cause."""
    sale_id = await make_sale(units=5)
    strategy = NaiveStrategy()
    outcomes = [await attempt(sessionmaker, strategy, sale_id, f"c{i}") for i in range(20)]

    assert outcomes == ["RESERVED"] * 5 + ["SOLD_OUT"] * 15
    report = await report_for(sessionmaker, sale_id)
    assert report.ok
    assert report.snapshot.reservations == 5
