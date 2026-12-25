"""The workers: their ticks, and the real processes."""

import asyncio
import os
import signal
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, nullcontext
from datetime import timedelta
from pathlib import Path

import pytest
from redis.asyncio import Redis
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db.models import (
    IdempotencyKey,
    Inventory,
    Order,
    Reservation,
    ReservationStatus,
    Sale,
    SaleStatus,
)
from app.services.checkout import start_checkout
from app.services.payments.webhooks import apply_event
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
from tests.payments import FakeProvider, captured, order_state
from workers import expiry_worker, sale_scheduler
from workers.common import WorkerContext, run_jobs, run_loop

Sessions = async_sessionmaker[AsyncSession]


@pytest.fixture
def context(settings: Settings, sessionmaker: Sessions, redis: Redis) -> WorkerContext:
    return WorkerContext(
        settings, sessionmaker, AtomicStrategy(), asyncio.Event(), redis, sessionmaker.kw["bind"]
    )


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
    sessionmaker: Sessions, make_sale: SaleFactory, settings: Settings, redis: Redis
) -> None:
    broken = await make_sale(status=SaleStatus.SCHEDULED, starts_in_s=-5)
    healthy = await make_sale(status=SaleStatus.SCHEDULED, starts_in_s=-5)

    class FailsForOne(AtomicStrategy):
        async def warm(self, session: AsyncSession, sale_id: uuid.UUID) -> None:
            if sale_id == broken:
                raise RuntimeError("cannot warm")

    await sale_scheduler.tick(
        WorkerContext(
            settings, sessionmaker, FailsForOne(), asyncio.Event(), redis, sessionmaker.kw["bind"]
        )
    )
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
    naive = WorkerContext(
        context.settings,
        sessionmaker,
        NaiveStrategy(),
        asyncio.Event(),
        context.redis,
        context.engine,
    )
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
    settings: Settings, module: str, log: Path | None = None, /, **env: str
) -> AsyncIterator[asyncio.subprocess.Process]:
    with log.open("wb") if log else nullcontext(asyncio.subprocess.DEVNULL) as stderr:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            module,
            env={
                **os.environ,
                "DATABASE_URL": settings.database_url,
                "REDIS_URL": settings.redis_url,
                "ENVIRONMENT": settings.environment,
                "INVENTORY_STRATEGY": "atomic",
                **env,
            },
            stderr=stderr,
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


async def age_key(
    sessions: Sessions, sale_id: uuid.UUID, key: str, hours: int, lease_s: int | None = None
) -> None:
    """Make a stored key `hours` old; with `lease_s`, also turn it into an unfinished request."""
    unfinished = {
        "status": "IN_PROGRESS",
        "locked_until": func.now() + timedelta(seconds=lease_s or 0),
        "response_code": None,
        "response_body": None,
    }
    async with sessions() as session, session.begin():
        await session.execute(
            update(IdempotencyKey)
            .where(IdempotencyKey.sale_id == sale_id, IdempotencyKey.key == key)
            .values(
                created_at=func.now() - timedelta(hours=hours),
                **({} if lease_s is None else unfinished),
            )
        )


async def keys(sessions: Sessions, sale_id: uuid.UUID) -> set[str]:
    async with sessions() as session:
        return set(
            await session.scalars(
                select(IdempotencyKey.key).where(IdempotencyKey.sale_id == sale_id)
            )
        )


async def test_cleanup_deletes_only_old_unused_keys(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    context: WorkerContext,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(expiry_worker, "KEYS_PER_TRANSACTION", 2)  # so it needs several batches
    sale_id = await make_sale(per_customer_limit=10)
    names = ["old1", "old2", "old3", "young", "locked", "live-lease", "dead-lease"]
    for name in names:
        assert await attempt(sessionmaker, context.strategy, sale_id, "a", key=name) == "RESERVED"
    for name in ("old1", "old2", "old3", "locked"):
        await age_key(sessionmaker, sale_id, name, hours=25)
    await age_key(sessionmaker, sale_id, "young", hours=23)
    await age_key(sessionmaker, sale_id, "live-lease", hours=25, lease_s=20)
    await age_key(sessionmaker, sale_id, "dead-lease", hours=25, lease_s=-1)

    async with sessionmaker() as other, other.begin():
        await other.execute(
            select(IdempotencyKey).where(IdempotencyKey.key == "locked").with_for_update()
        )
        await asyncio.wait_for(expiry_worker.delete_old_keys(context), timeout=5)  # does not wait
    assert await keys(sessionmaker, sale_id) == {"young", "locked", "live-lease"}

    # A forgotten key is a new request; a remembered one is not.
    before = (await report_for(sessionmaker, sale_id)).snapshot.reservations
    for name in ("old1", "young"):
        assert await attempt(sessionmaker, context.strategy, sale_id, "a", key=name) == "RESERVED"
    assert (await report_for(sessionmaker, sale_id)).snapshot.reservations == before + 1


async def test_failing_cleanup_does_not_stop_expiry(
    sessionmaker: Sessions, make_sale: SaleFactory, context: WorkerContext
) -> None:
    sale_id = await make_sale()
    await hold(sessionmaker, context.strategy, sale_id, "a")
    await make_overdue(sessionmaker, sale_id=sale_id)
    failures = 0

    async def broken_cleanup(_: WorkerContext) -> None:
        nonlocal failures
        failures += 1
        raise RuntimeError("cleanup is broken")

    async def expire_after_the_failure(context: WorkerContext) -> None:
        if failures:
            await expiry_worker.tick(context)
            context.stop.set()

    jobs = [(broken_cleanup, lambda _: 10), (expire_after_the_failure, lambda _: 10)]
    await asyncio.wait_for(run_jobs(context, jobs), timeout=5)
    assert (await report_for(sessionmaker, sale_id)).snapshot.held_units == 0


async def test_expiry_worker_process_deletes_old_keys(
    settings: Settings, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    assert await attempt(sessionmaker, AtomicStrategy(), sale_id, "a", key="old") == "RESERVED"
    await age_key(sessionmaker, sale_id, "old", hours=25)
    async with worker_process(settings, "workers.expiry_worker") as process:
        async with asyncio.timeout(20):
            while await keys(sessionmaker, sale_id):  # noqa: ASYNC110 (another process does it)
                await asyncio.sleep(0.05)
        process.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(process.wait(), timeout=5) == 0


async def test_unpaid_orders_fail_when_their_hold_is_over(
    sessionmaker: Sessions, make_sale: SaleFactory, context: WorkerContext
) -> None:
    async def order_for(sale_id: uuid.UUID) -> str:
        hold_id = await hold(sessionmaker, context.strategy, sale_id, "a")
        async with sessionmaker() as session:
            started = await start_checkout(
                session,
                context.strategy,
                FakeProvider(),
                reservation_id=hold_id,
                customer_id="a",
                idempotency_key="k",
            )
        return started.checkout.provider_order_id

    async def pay(order: str) -> None:
        async with sessionmaker() as session:
            await apply_event(session, context.strategy, "mock", captured(order))

    async def status(order: str) -> str:
        return (await order_state(sessionmaker, order)).order

    overdue, live, paid, locked = [await make_sale() for _ in range(4)]
    orders = {sale_id: await order_for(sale_id) for sale_id in (overdue, live, paid, locked)}
    await pay(orders[paid])
    for sale_id in (overdue, paid, locked):
        await make_overdue(sessionmaker, sale_id=sale_id)

    await expiry_worker.fail_unpaid_orders(context)
    assert await status(orders[overdue]) == "PENDING_PAYMENT"  # the hold has not ended yet
    await expiry_worker.tick(context)
    async with sessionmaker() as webhook, webhook.begin():
        await webhook.execute(select(Order).where(Order.sale_id == locked).with_for_update())
        await asyncio.wait_for(expiry_worker.fail_unpaid_orders(context), timeout=5)
    assert [await status(orders[s]) for s in (overdue, live, paid, locked)] == [
        "FAILED",
        "PENDING_PAYMENT",
        "PAID",
        "PENDING_PAYMENT",
    ]
    await expiry_worker.fail_unpaid_orders(context)
    assert await status(orders[locked]) == "FAILED"
    await pay(orders[overdue])  # late, but the units are free
    assert await status(orders[overdue]) == "PAID"
    for sale_id in orders:
        report = await report_for(sessionmaker, sale_id)
        assert report.ok, report.checks


async def test_i4_sees_units_and_money_that_do_not_belong_together(
    sessionmaker: Sessions, make_sale: SaleFactory, context: WorkerContext
) -> None:
    sale_id = await make_sale()
    hold_id = await hold(sessionmaker, context.strategy, sale_id, "a")
    async with sessionmaker() as session, session.begin():
        assert await context.strategy.commit_sale(session, hold_id)  # units without a payment
    failed = {c.id for c in (await report_for(sessionmaker, sale_id)).checks if c.status == "fail"}
    assert failed == {"I4"}
