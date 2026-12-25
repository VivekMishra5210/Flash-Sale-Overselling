"""Repairing counters in Postgres while buyers go on, and leaving broken strategies alone."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from typing import Any

import pytest
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import Settings
from app.db.models import DriftReport, Inventory, Sale
from app.db.session import create_engine
from app.services.reconcile import Outcome, reconcile_sale
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import InventoryStrategy
from app.strategies.local_lock import LocalLockStrategy
from app.strategies.naive import NaiveStrategy
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.pessimistic import PessimisticStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from tests.concurrency.helpers import Sessions, attempt, hold, report_for, wait_until_blocked
from tests.conftest import SaleFactory
from tests.integration.test_redis_lua import warm
from tests.payments import FakeProvider

CORRECT = [AtomicStrategy(), PessimisticStrategy(), OptimisticStrategy(50, 5)]
NAMES = [strategy.name for strategy in CORRECT]


@pytest.fixture
async def engine(settings: Settings) -> AsyncIterator[AsyncEngine]:
    engine = create_engine(settings.database_url, 5)
    yield engine
    await engine.dispose()


async def damage(sessions: Sessions, sale_id: uuid.UUID, **counters: int) -> None:
    async with sessions() as session, session.begin():
        await session.execute(
            update(Inventory).where(Inventory.sale_id == sale_id).values(**counters)
        )


async def everything(sessions: Sessions, sale_id: uuid.UUID) -> dict[str, list[Any]]:
    """Every row of the sale, as text."""
    async with sessions() as session:
        return {
            table: list(
                await session.scalars(
                    text(f"SELECT t::text FROM {table} t WHERE sale_id = :s ORDER BY 1"),
                    {"s": sale_id},
                )
            )
            for table in ("inventory", "inventory_ledger", "reservations", "orders")
        }


async def reported(sessions: Sessions, sale_id: uuid.UUID) -> list[tuple[str, str]]:
    async with sessions() as session:
        rows = await session.execute(
            select(DriftReport.kind, DriftReport.action)
            .where(DriftReport.sale_id == sale_id)
            .order_by(DriftReport.id)
        )
        return [(row.kind, row.action) for row in rows]


async def sale_status(sessions: Sessions, sale_id: uuid.UUID) -> str | None:
    async with sessions() as session:
        return await session.scalar(select(Sale.status).where(Sale.id == sale_id))


@pytest.mark.parametrize("strategy", CORRECT, ids=NAMES)
async def test_damaged_counters_are_repaired_during_a_burst(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    engine: AsyncEngine,
    strategy: InventoryStrategy,
) -> None:
    sale_id = await make_sale(units=30)
    await hold(sessionmaker, strategy, sale_id, "first")
    await damage(sessionmaker, sale_id, available=20)  # 9 units forgotten

    async def reconcile_often() -> list[Outcome]:
        return [await reconcile_sale(engine, strategy, FakeProvider(), sale_id) for _ in range(15)]

    buyers = [attempt(sessionmaker, strategy, sale_id, f"c{i}") for i in range(60)]
    outcomes, *results = await asyncio.gather(reconcile_often(), *buyers)
    assert outcomes.count(Outcome.REPAIRED) == 1
    assert set(outcomes) == {Outcome.REPAIRED, Outcome.OK}
    # A few may have been refused before the repair; the units are there for the next ones.
    more = [await attempt(sessionmaker, strategy, sale_id, f"d{i}") for i in range(40)]
    assert (results + more).count("RESERVED") == 29
    report = await report_for(sessionmaker, sale_id)
    assert (report.ok, report.snapshot.available, report.snapshot.held) == (True, 0, 30)
    assert await sale_status(sessionmaker, sale_id) == "SOLD_OUT"


async def test_an_optimistic_buyer_who_read_before_the_repair_must_read_again(
    sessionmaker: Sessions, make_sale: SaleFactory, engine: AsyncEngine
) -> None:
    """They hold no lock. Only a new version tells them that their numbers are outdated."""
    sale_id = await make_sale(units=5)
    await damage(sessionmaker, sale_id, available=3)
    async with sessionmaker() as session:
        read = await session.scalar(select(Inventory.version).where(Inventory.sale_id == sale_id))
        await session.rollback()
        repaired = await reconcile_sale(engine, OptimisticStrategy(50, 5), FakeProvider(), sale_id)
        assert repaired is Outcome.REPAIRED
        written = await session.scalar(
            update(Inventory)
            .where(Inventory.sale_id == sale_id, Inventory.version == read)
            .values(available=2)
            .returning(Inventory.available)
        )
    assert written is None


@pytest.mark.parametrize("strategy", CORRECT, ids=NAMES)
async def test_a_reservation_that_is_being_written_is_counted_once(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    engine: AsyncEngine,
    strategy: InventoryStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The buyer has changed the counters and not committed. The repair must wait for that."""
    sale_id = await make_sale(units=5)
    await damage(sessionmaker, sale_id, held=1)
    wrote, go_on = asyncio.Event(), asyncio.Event()
    real = strategy.reserve

    async def write_then_wait(*args: Any) -> Any:
        result = await real(*args)
        wrote.set()
        await go_on.wait()
        return result

    monkeypatch.setattr(strategy, "reserve", write_then_wait)
    buyer = asyncio.create_task(attempt(sessionmaker, strategy, sale_id, "a"))
    await wrote.wait()
    repair = asyncio.create_task(reconcile_sale(engine, strategy, FakeProvider(), sale_id))
    await wait_until_blocked(sessionmaker)
    go_on.set()
    assert await buyer == "RESERVED"
    assert await repair is Outcome.REPAIRED
    report = await report_for(sessionmaker, sale_id)
    assert (report.ok, report.snapshot.available, report.snapshot.held) == (True, 4, 1)


@pytest.mark.parametrize("strategy", [NaiveStrategy(race_delay_ms=20), LocalLockStrategy()])
@pytest.mark.parametrize("oversold", [True, False])
async def test_a_strategy_that_loses_updates_keeps_its_evidence(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    engine: AsyncEngine,
    strategy: InventoryStrategy,
    oversold: bool,
) -> None:
    sale_id = await make_sale(units=5)
    naive = NaiveStrategy(race_delay_ms=20)
    buyers = 40 if oversold else 3  # three at once lose updates, but there are enough units
    await asyncio.gather(*(attempt(sessionmaker, naive, sale_id, f"c{i}") for i in range(buyers)))
    before, report = (
        await everything(sessionmaker, sale_id),
        await report_for(sessionmaker, sale_id),
    )
    assert not report.ok
    for _ in range(3):
        assert await reconcile_sale(engine, strategy, FakeProvider(), sale_id) is Outcome.REPORTED
    assert await everything(sessionmaker, sale_id) == before
    after = await report_for(sessionmaker, sale_id)
    assert (after.checks, after.snapshot) == (report.checks, report.snapshot)
    kind = "OVERSOLD" if oversold else "COUNTERS"
    assert await reported(sessionmaker, sale_id) == [(kind, "REPORTED")]


async def test_an_oversold_sale_is_only_reported_whatever_runs(
    sessionmaker: Sessions, make_sale: SaleFactory, engine: AsyncEngine
) -> None:
    sale_id = await make_sale(units=2)
    naive = NaiveStrategy(race_delay_ms=20)
    await asyncio.gather(*(attempt(sessionmaker, naive, sale_id, f"c{i}") for i in range(20)))
    before = await everything(sessionmaker, sale_id)
    assert (
        await reconcile_sale(engine, AtomicStrategy(), FakeProvider(), sale_id) is Outcome.REPORTED
    )
    assert await everything(sessionmaker, sale_id) == before


@pytest.mark.parametrize("in_redis", [False, True])
async def test_the_status_follows_the_stock_but_an_ended_sale_stays_ended(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    engine: AsyncEngine,
    redis_lua: RedisLuaStrategy,
    in_redis: bool,
) -> None:
    strategy: InventoryStrategy = redis_lua if in_redis else AtomicStrategy()
    sale_id = await make_sale(units=5)
    if in_redis:
        await warm(sessionmaker, redis_lua, sale_id)
    for status, expected in (("SOLD_OUT", "LIVE"), ("ENDED", "ENDED")):
        async with sessionmaker() as session, session.begin():
            await session.execute(update(Sale).where(Sale.id == sale_id).values(status=status))
        await reconcile_sale(engine, strategy, FakeProvider(), sale_id)
        assert await sale_status(sessionmaker, sale_id) == expected
    assert await reported(sessionmaker, sale_id) == [("SALE_STATUS", "REPAIRED")]


async def test_a_sale_of_another_strategy_is_not_touched(
    sessionmaker: Sessions, make_sale: SaleFactory, engine: AsyncEngine, redis_lua: RedisLuaStrategy
) -> None:
    ours, theirs = await make_sale(units=5), await make_sale(units=5)
    await warm(sessionmaker, redis_lua, theirs)
    for sale_id in (ours, theirs):
        await damage(sessionmaker, sale_id, available=1)
    assert await reconcile_sale(engine, AtomicStrategy(), FakeProvider(), theirs) is Outcome.SKIPPED
    assert await reconcile_sale(engine, redis_lua, FakeProvider(), ours) is Outcome.SKIPPED
