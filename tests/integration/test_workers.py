"""The workers: their ticks, and the real processes."""

import asyncio
import os
import signal
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db.models import Inventory, Reservation, ReservationStatus, Sale, SaleStatus
from app.strategies.atomic import AtomicStrategy
from app.strategies.naive import NaiveStrategy
from tests.concurrency.helpers import (
    attempt,
    hold,
    make_overdue,
    report_for,
    returns_per_hold,
    sale_status,
    wait_until_blocked,
)
from tests.conftest import SaleFactory
from workers import expiry_worker, sale_scheduler
from workers.common import WorkerContext, run_loop

Sessions = async_sessionmaker[AsyncSession]


@pytest.fixture
def context(settings: Settings, sessionmaker: Sessions) -> WorkerContext:
    return WorkerContext(settings, sessionmaker, AtomicStrategy(), asyncio.Event())


async def set_times(
    sessions: Sessions, sale_id: uuid.UUID, *, starts_in_s: float, ends_in_s: float
) -> None:
    async with sessions() as session, session.begin():
        await session.execute(
            update(Sale)
            .where(Sale.id == sale_id)
            .values(
                starts_at=func.now() + timedelta(seconds=starts_in_s),
                ends_at=func.now() + timedelta(seconds=ends_in_s),
            )
        )


async def test_sale_goes_through_its_whole_life(
    sessionmaker: Sessions, make_sale: SaleFactory, context: WorkerContext
) -> None:
    sale_id = await make_sale(status=SaleStatus.SCHEDULED)
    for starts_in_s, ends_in_s, expected in (
        (120, 3600, SaleStatus.SCHEDULED),  # too early
        (59, 3600, SaleStatus.WARMING),
        (30, 3600, SaleStatus.WARMING),  # warm, waiting for its start
        (0, 3600, SaleStatus.LIVE),
        (-60, 60, SaleStatus.LIVE),
        (-60, 0, SaleStatus.ENDED),
    ):
        await set_times(sessionmaker, sale_id, starts_in_s=starts_in_s, ends_in_s=ends_in_s)
        await sale_scheduler.tick(context)
        assert await sale_status(sessionmaker, sale_id) == expected


@pytest.mark.parametrize(
    ("status", "starts_in_s", "ends_in_s", "expected"),
    [
        (SaleStatus.SCHEDULED, -60, 60, SaleStatus.LIVE),  # missed the start: both steps at once
        (SaleStatus.SCHEDULED, -60, -1, SaleStatus.ENDED),  # missed the whole sale
        (SaleStatus.WARMING, -60, -1, SaleStatus.ENDED),
        (SaleStatus.SOLD_OUT, -60, -1, SaleStatus.ENDED),
        (SaleStatus.SOLD_OUT, -60, 60, SaleStatus.SOLD_OUT),
    ],
)
async def test_scheduler_catches_up_after_downtime(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    context: WorkerContext,
    status: SaleStatus,
    starts_in_s: int,
    ends_in_s: int,
    expected: SaleStatus,
) -> None:
    sale_id = await make_sale(status=status, starts_in_s=starts_in_s, ends_in_s=ends_in_s)
    await asyncio.gather(sale_scheduler.tick(context), sale_scheduler.tick(context))  # two of them
    await sale_scheduler.tick(context)  # a sale one of them skipped as locked
    assert await sale_status(sessionmaker, sale_id) == expected


async def test_one_sale_that_cannot_warm_does_not_stop_the_others(
    sessionmaker: Sessions, make_sale: SaleFactory, settings: Settings
) -> None:
    broken = await make_sale(status=SaleStatus.SCHEDULED, starts_in_s=-5)
    healthy = await make_sale(status=SaleStatus.SCHEDULED, starts_in_s=-5)

    class FailsForOne(AtomicStrategy):
        async def warm(self, sale_id: uuid.UUID) -> None:
            if sale_id == broken:
                raise RuntimeError("cannot warm")

    await sale_scheduler.tick(WorkerContext(settings, sessionmaker, FailsForOne(), asyncio.Event()))
    assert await sale_status(sessionmaker, broken) == SaleStatus.SCHEDULED
    assert await sale_status(sessionmaker, healthy) == SaleStatus.LIVE


async def test_one_damaged_sale_does_not_stop_expiry_of_the_others(
    sessionmaker: Sessions, make_sale: SaleFactory, context: WorkerContext
) -> None:
    damaged, healthy = await make_sale(), await make_sale()
    for sale_id in (damaged, healthy):
        assert await attempt(sessionmaker, context.strategy, sale_id, "a") == "RESERVED"
        await make_overdue(sessionmaker, sale_id=sale_id)
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Inventory).where(Inventory.sale_id == damaged).values(held=0))
    await expiry_worker.tick(context)

    assert (await report_for(sessionmaker, healthy)).snapshot.held_units == 0
    assert (await report_for(sessionmaker, damaged)).snapshot.held_units == 1  # rolled back
    # `naive` damages its own counters, so its expiry has to cope with them.
    naive = WorkerContext(context.settings, sessionmaker, NaiveStrategy(), asyncio.Event())
    await expiry_worker.tick(naive)
    assert (await report_for(sessionmaker, damaged)).snapshot.held_units == 0


async def test_failing_tick_is_retried_until_stopped(context: WorkerContext) -> None:
    calls = 0

    async def flaky(_: WorkerContext) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("database is down")
        context.stop.set()

    await asyncio.wait_for(run_loop(context, flaky, interval_s=0.01), timeout=5)
    assert calls == 2


@asynccontextmanager
async def worker_process(
    settings: Settings, module: str, **env: str
) -> AsyncIterator[asyncio.subprocess.Process]:
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        module,
        env={
            **os.environ,
            "DATABASE_URL": settings.database_url,
            "INVENTORY_STRATEGY": "atomic",
            **env,
        },
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        yield process
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()


async def test_two_expiry_worker_processes_return_each_hold_once(
    settings: Settings, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=300)
    async with sessionmaker() as session, session.begin():
        tenant_id = await session.scalar(select(Sale.tenant_id).where(Sale.id == sale_id))
        rows = [
            {
                "id": uuid.uuid4(),
                "tenant_id": tenant_id,
                "sale_id": sale_id,
                "customer_id": f"c{i}",
                "quantity": 1,
                "status": ReservationStatus.HELD,
            }
            for i in range(300)
        ]
        await session.execute(
            insert(Reservation).values(expires_at=func.now() + timedelta(hours=1)), rows
        )
        await session.execute(
            text(
                "INSERT INTO inventory_ledger (tenant_id, sale_id, reservation_id, event_type, "
                "delta_available, delta_held, delta_sold) "
                "SELECT tenant_id, sale_id, id, 'RESERVED', -1, 1, 0 FROM reservations "
                "WHERE sale_id = :sale_id"
            ),
            {"sale_id": sale_id},
        )
        await session.execute(
            update(Inventory).where(Inventory.sale_id == sale_id).values(available=0, held=300)
        )
    assert (await report_for(sessionmaker, sale_id)).ok

    small = {"EXPIRY_BATCH_SIZE": "5", "EXPIRY_INTERVAL_MS": "10"}
    module = "workers.expiry_worker"
    async with (
        worker_process(settings, module, **small) as one,
        worker_process(settings, module, **small) as two,
    ):
        await make_overdue(sessionmaker, sale_id=sale_id)
        async with asyncio.timeout(30):
            while (await report_for(sessionmaker, sale_id)).snapshot.held_units:  # noqa: ASYNC110 (another process does it)
                await asyncio.sleep(0.05)
        for process in (one, two):
            process.send_signal(signal.SIGTERM)
        codes = await asyncio.wait_for(asyncio.gather(one.wait(), two.wait()), timeout=10)

    assert list(codes) == [0, 0]
    returns = await returns_per_hold(sessionmaker, sale_id)
    assert len(returns) == 300
    assert set(returns.values()) == {1}
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert (report.snapshot.available, report.snapshot.held) == (300, 0)


async def test_sigterm_lets_the_current_batch_finish(
    settings: Settings, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1)
    await hold(sessionmaker, AtomicStrategy(), sale_id, "a")
    await make_overdue(sessionmaker, sale_id=sale_id)
    async with sessionmaker() as session, session.begin():
        # The worker claims the hold, then has to wait for this lock in the middle of its batch.
        await session.execute(
            select(Inventory).where(Inventory.sale_id == sale_id).with_for_update()
        )
        async with worker_process(settings, "workers.expiry_worker") as process:
            await wait_until_blocked(sessionmaker, timeout_s=20)
            process.send_signal(signal.SIGTERM)
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(process.wait(), timeout=0.5)
            await session.commit()
            assert await asyncio.wait_for(process.wait(), timeout=10) == 0

    report = await report_for(sessionmaker, sale_id)
    assert (report.snapshot.held_units, report.snapshot.available) == (0, 1)
    assert report.ok, report.checks


async def test_idle_scheduler_stops_on_sigterm(settings: Settings) -> None:
    async with worker_process(settings, "workers.sale_scheduler") as process:
        await asyncio.sleep(2)  # past start-up, inside the pause between ticks
        assert process.returncode is None
        process.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(process.wait(), timeout=5) == 0
