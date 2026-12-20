"""The strategies that must never oversell, against real Postgres.

Two kinds of test: many buyers at once, and a forced overlap where buyer A's transaction is held
open while buyer B runs, so the result does not depend on lucky timing.
"""

import asyncio
from collections.abc import Callable

import pytest
from sqlalchemy import select

from app.db.models import Inventory
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import CustomerLimitReached, InventoryStrategy, Reserved, SoldOut
from app.strategies.local_lock import LocalLockStrategy
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.pessimistic import PessimisticStrategy
from tests.concurrency.helpers import (
    Sessions,
    attempt,
    command_for,
    report_for,
    wait_until_blocked,
)
from tests.conftest import SaleFactory

StrategyBuilder = Callable[[], InventoryStrategy]


def optimistic() -> OptimisticStrategy:
    return OptimisticStrategy(max_attempts=10, backoff_ms=5)


DB_STRATEGIES = [
    pytest.param(PessimisticStrategy, id="pessimistic"),
    pytest.param(AtomicStrategy, id="atomic"),
    pytest.param(optimistic, id="optimistic"),
]
# One instance = one process. The delay is one that makes the unlocked code oversell.
ALL_CORRECT = [pytest.param(lambda: LocalLockStrategy(race_delay_ms=5), id="local_lock")]
ALL_CORRECT += DB_STRATEGIES


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_many_buyers_never_oversell(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    sale_id = await make_sale(units=10)
    strategy = build()
    outcomes = await asyncio.gather(
        *(attempt(sessionmaker, strategy, sale_id, f"c{i}") for i in range(100))
    )

    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    reserved = outcomes.count("RESERVED")
    conflicts = outcomes.count("RESERVATION_CONFLICT")
    assert reserved + conflicts + outcomes.count("SOLD_OUT") == 100
    assert report.snapshot.held_units == reserved <= 10
    # Only optimistic may give up on a buyer while units remain.
    if conflicts == 0:
        assert reserved == 10
    else:
        assert strategy.name == "optimistic"


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_one_customer_never_exceeds_the_limit(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    """Regression: a limit check inside the atomic UPDATE let one customer take 2 units.

    The test holds the row lock until the requests are queued behind it. Otherwise the first one
    can finish before the others start, and even the broken version passes."""
    sale_id = await make_sale(units=100, per_customer_limit=1)
    strategy = build()
    async with sessionmaker() as gate, gate.begin():
        await gate.execute(select(Inventory).where(Inventory.sale_id == sale_id).with_for_update())
        buyers = [
            asyncio.create_task(attempt(sessionmaker, strategy, sale_id, "same-buyer"))
            for _ in range(15)
        ]
        # local_lock lets one request at a time reach Postgres; the rest wait in the process.
        await wait_until_blocked(sessionmaker, 1 if strategy.name == "local_lock" else 15)
    outcomes = await asyncio.gather(*buyers)

    assert outcomes.count("RESERVED") == 1
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert (report.snapshot.available, report.snapshot.reservations) == (99, 1)


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_mixed_quantities_keep_counters_and_reservations_equal(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    sale_id = await make_sale(units=25, per_customer_limit=4)
    strategy = build()
    # 20 customers, 3 requests each: both the stock and the limit are contended.
    outcomes = await asyncio.gather(
        *(
            attempt(sessionmaker, strategy, sale_id, f"c{i % 20}", quantity=i % 3 + 1)
            for i in range(60)
        )
    )
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.reservations == outcomes.count("RESERVED") > 0


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_rejection_changes_nothing_even_if_the_caller_commits(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    strategy = build()
    sale_id = await make_sale(units=2, per_customer_limit=1)
    assert await attempt(sessionmaker, strategy, sale_id, "a") == "RESERVED"
    before = (await report_for(sessionmaker, sale_id)).snapshot

    over_limit = await command_for(sessionmaker, sale_id, "a")
    too_many = await command_for(sessionmaker, sale_id, "b", quantity=2)
    async with sessionmaker() as session, session.begin():
        assert await strategy.reserve(session, over_limit) == CustomerLimitReached()
    async with sessionmaker() as session, session.begin():
        assert await strategy.reserve(session, too_many) == SoldOut()

    after = await report_for(sessionmaker, sale_id)
    assert after.snapshot == before
    assert after.ok


@pytest.mark.parametrize("build", DB_STRATEGIES)
@pytest.mark.parametrize(
    ("units", "second_customer", "first_commits", "expected"),
    [
        pytest.param(1, "b", True, "SOLD_OUT", id="last-unit"),
        pytest.param(5, "a", True, "CUSTOMER_LIMIT_REACHED", id="same-customer"),
        pytest.param(1, "b", False, "RESERVED", id="first-rolls-back"),
    ],
)
async def test_second_buyer_waits_then_sees_the_outcome_of_the_first(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    build: StrategyBuilder,
    units: int,
    second_customer: str,
    first_commits: bool,
    expected: str,
) -> None:
    sale_id = await make_sale(units=units, per_customer_limit=1)
    strategy = build()
    first = await command_for(sessionmaker, sale_id, "a")
    async with sessionmaker() as session:
        transaction = await session.begin()
        assert await strategy.reserve(session, first) == Reserved()
        second = asyncio.create_task(attempt(sessionmaker, strategy, sale_id, second_customer))
        await wait_until_blocked(sessionmaker)
        assert not second.done()
        await (transaction.commit() if first_commits else transaction.rollback())

    assert await asyncio.wait_for(second, timeout=5) == expected
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.reservations == 1
