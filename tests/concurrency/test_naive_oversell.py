"""Evidence, not a failure: the naive strategy oversells when requests overlap, and only then."""

import asyncio

from app.services.invariants import CheckStatus
from app.strategies.naive import NaiveStrategy
from tests.concurrency.helpers import Sessions, attempt, report_for, statuses
from tests.conftest import SaleFactory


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
    result = statuses(report)
    assert result["I1"] is CheckStatus.FAIL
    assert result["I2"] is CheckStatus.FAIL
    assert result["I3"] is CheckStatus.PASS
    assert result["I5"] is CheckStatus.FAIL  # the ledger kept what the counters lost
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
    assert statuses(report)["I6"] is CheckStatus.FAIL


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
