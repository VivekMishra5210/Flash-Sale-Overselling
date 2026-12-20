"""Release, expiry and reserve at the same time: every hold returns its stock exactly once."""

import asyncio
import random
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import Reservation, Sale, SaleStatus
from app.services.invariants import CheckStatus
from app.strategies import optimistic
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import ReserveCommand, Reserved
from app.strategies.local_lock import LocalLockStrategy
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.queries import customer_units
from tests.concurrency.helpers import (
    Sessions,
    attempt,
    command_for,
    expire,
    hold,
    make_overdue,
    release,
    report_for,
    returns_per_hold,
    sale_status,
    statuses,
    wait_until_blocked,
)
from tests.concurrency.strategies import DB_STRATEGIES, StrategyBuilder
from tests.conftest import SaleFactory

DEADLOCK_DETECTED = "40P01"


@pytest.mark.parametrize("build", DB_STRATEGIES)
async def test_release_and_expiry_of_the_same_holds_return_stock_once(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    """The real race. `now()` is fixed when a transaction starts, so a release that began just
    before the deadline and an expiry that began just after it may both take the hold."""
    sale_id = await make_sale(units=8)
    strategy = build()
    holds = [await hold(sessionmaker, strategy, sale_id, f"c{i}") for i in range(8)]
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Reservation)
            .where(Reservation.sale_id == sale_id)
            .values(expires_at=func.now() + timedelta(seconds=1))
        )

    ready = asyncio.Barrier(len(holds) + 1)
    go = asyncio.Event()

    async def release_started_before_the_deadline(reservation_id: uuid.UUID) -> bool:
        async with sessionmaker() as session, session.begin():
            live = await session.scalar(
                select(Reservation.expires_at > func.now()).where(Reservation.id == reservation_id)
            )
            assert live  # fixes now() for this transaction
            await ready.wait()
            await go.wait()
            return await strategy.release(session, reservation_id)

    releases = [asyncio.create_task(release_started_before_the_deadline(h)) for h in holds]
    await ready.wait()
    async with sessionmaker() as session:
        await session.execute(text("SELECT pg_sleep(1.1)"))  # past the deadline
    go.set()
    expired = sum(await asyncio.gather(*(expire(sessionmaker, strategy, sale_id, 3) for _ in "ab")))
    released = sum(await asyncio.gather(*releases))
    expired += await expire(sessionmaker, strategy, sale_id)  # anything both sides left

    assert released + expired == 8
    assert await returns_per_hold(sessionmaker, sale_id) == dict.fromkeys(holds, 1)
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert (report.snapshot.available, report.snapshot.held) == (8, 0)


@pytest.mark.parametrize("release_first", [True, False])
async def test_the_loser_of_release_against_expiry_changes_nothing(
    sessionmaker: Sessions, make_sale: SaleFactory, release_first: bool
) -> None:
    """The same race with a fixed order: the winner's transaction is still open."""
    sale_id = await make_sale(units=1)
    strategy = AtomicStrategy()
    reservation_id = await hold(sessionmaker, strategy, sale_id, "a")
    async with sessionmaker() as releasing, releasing.begin():
        await releasing.execute(select(func.now()))  # the release starts before the deadline
        async with sessionmaker() as session, session.begin():
            await session.execute(
                update(Reservation)
                .where(Reservation.id == reservation_id)
                # After the release began, but already past for anyone who starts now.
                .values(expires_at=func.now())
            )
        if release_first:
            assert await strategy.release(releasing, reservation_id) is True
            # Skipped, not waited for.
            assert await asyncio.wait_for(expire(sessionmaker, strategy, sale_id), timeout=5) == 0
        else:
            async with sessionmaker() as expiring, expiring.begin():
                assert await strategy.expire_due(expiring, sale_id, 10) == 1
                waiting = asyncio.create_task(strategy.release(releasing, reservation_id))
                await wait_until_blocked(sessionmaker)
            assert await asyncio.wait_for(waiting, timeout=5) is False

    assert await returns_per_hold(sessionmaker, sale_id) == {reservation_id: 1}
    assert (await report_for(sessionmaker, sale_id)).ok


async def test_a_second_expiry_worker_takes_other_holds(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=10)
    strategy = AtomicStrategy()
    holds = [await hold(sessionmaker, strategy, sale_id, f"c{i}") for i in range(10)]
    await make_overdue(sessionmaker, sale_id=sale_id)
    async with sessionmaker() as session, session.begin():
        assert await strategy.expire_due(session, sale_id, 5) == 5
        second = asyncio.create_task(expire(sessionmaker, strategy, sale_id, 5))
        await wait_until_blocked(sessionmaker)  # on the inventory row, with its own five holds
    assert await asyncio.wait_for(second, timeout=5) == 5

    assert await returns_per_hold(sessionmaker, sale_id) == dict.fromkeys(holds, 1)
    assert (await report_for(sessionmaker, sale_id)).ok


@pytest.mark.parametrize("build", DB_STRATEGIES)
async def test_reserve_release_and_expiry_under_load_never_deadlock(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    """Few units, so SOLD_OUT flips back and forth, and short deadlines, so expiry always has work.
    Two sales share the expiry workers.

    Release and expiry only compete for a hold around its deadline, so half of the releases start
    just before it and act just after it. Without that, even a wrong lock order passes."""
    sale_ids = [await make_sale(units=5, per_customer_limit=2) for _ in range(2)]
    strategy = build()
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id.in_(sale_ids)).values(hold_ttl_seconds=1))
    deadlocks: list[str] = []
    done = {"reserved": 0, "released": 0, "expired": 0}
    buying = True

    def note(exc: DBAPIError) -> None:
        if getattr(exc.orig, "sqlstate", None) != DEADLOCK_DETECTED:
            raise exc
        deadlocks.append(str(exc))

    async def release_at_the_deadline(reservation_id: uuid.UUID) -> None:
        async with sessionmaker() as session:
            left = await session.scalar(
                select(
                    func.extract("epoch", Reservation.expires_at - func.clock_timestamp())
                ).where(Reservation.id == reservation_id)
            )
        await asyncio.sleep(max(0.0, float(left or 0) - 0.05))
        async with sessionmaker() as session, session.begin():
            await session.execute(select(func.now()))  # fixes now() before the deadline
            await asyncio.sleep(0.05)
            done["released"] += await strategy.release(session, reservation_id)

    async def buyer(number: int) -> None:
        rng = random.Random(number)
        for turn in range(12):
            sale_id = sale_ids[turn % 2]
            try:
                reservation_id = await hold(sessionmaker, strategy, sale_id, f"c{number}")
                done["reserved"] += 1
                choice = rng.random()
                if choice < 0.5:
                    await release_at_the_deadline(reservation_id)
                elif choice < 0.8:  # the others are left to expire
                    await asyncio.sleep(rng.uniform(0, 0.05))
                    await release(sessionmaker, strategy, reservation_id, f"c{number}")
                    done["released"] += 1
            except AppError:
                await asyncio.sleep(rng.uniform(0, 0.3))  # sold out, at the limit, or a conflict
            except DBAPIError as exc:
                note(exc)

    async def expirer() -> None:
        while buying:
            for sale_id in sale_ids:
                try:
                    done["expired"] += await expire(sessionmaker, strategy, sale_id, limit=3)
                except DBAPIError as exc:
                    note(exc)
            await asyncio.sleep(0.005)

    expirers = [asyncio.create_task(expirer()) for _ in range(2)]
    await asyncio.gather(*(buyer(n) for n in range(30)))
    buying = False
    await asyncio.gather(*expirers)

    assert deadlocks == []
    assert all(count > 0 for count in done.values()), done
    for sale_id in sale_ids:
        report = await report_for(sessionmaker, sale_id)
        assert report.ok, report.checks
        sold_out = report.snapshot.available == 0
        expected = SaleStatus.SOLD_OUT if sold_out else SaleStatus.LIVE
        assert await sale_status(sessionmaker, sale_id) == expected


@pytest.mark.parametrize("build", DB_STRATEGIES)
async def test_release_while_the_last_unit_is_being_sold_reopens_the_sale(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    sale_id = await make_sale(units=2)
    strategy = build()
    first = await hold(sessionmaker, strategy, sale_id, "a")
    last_unit = await command_for(sessionmaker, sale_id, "b")
    async with sessionmaker() as session, session.begin():
        assert await strategy.reserve(session, last_unit) == Reserved()  # SOLD_OUT, uncommitted
        releasing = asyncio.create_task(release(sessionmaker, strategy, first, "a"))
        await wait_until_blocked(sessionmaker)
    await asyncio.wait_for(releasing, timeout=5)

    assert await sale_status(sessionmaker, sale_id) == SaleStatus.LIVE
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.available == 1


async def test_a_sale_that_ends_during_a_reserve_stays_ended(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1)
    strategy = AtomicStrategy()
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.id == sale_id).values(status=SaleStatus.ENDED)
        )
        # Saw the sale LIVE; takes the last unit and now wants to set SOLD_OUT.
        buying = asyncio.create_task(hold(sessionmaker, strategy, sale_id, "a"))
        await wait_until_blocked(sessionmaker)
    reservation_id = await asyncio.wait_for(buying, timeout=5)
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.ENDED

    await release(sessionmaker, strategy, reservation_id, "a")  # must not reopen it either
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.ENDED
    assert (await report_for(sessionmaker, sale_id)).ok


async def test_optimistic_reserve_notices_units_returned_after_its_read(
    sessionmaker: Sessions, make_sale: SaleFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Regression: without `version + 1` on the way back, the reserve overwrites the units."""
    sale_id = await make_sale(units=5)
    strategy = OptimisticStrategy(max_attempts=3, backoff_ms=0)
    returned = await hold(sessionmaker, strategy, sale_id, "a")

    async def release_after_the_read(session: AsyncSession, command: ReserveCommand) -> int:
        monkeypatch.setattr(optimistic, "customer_units", customer_units)  # only the first time
        await release(sessionmaker, strategy, returned, "a")
        return await customer_units(session, command)

    monkeypatch.setattr(optimistic, "customer_units", release_after_the_read)
    assert await attempt(sessionmaker, strategy, sale_id, "b") == "RESERVED"

    assert strategy.contention.conflicts == 1
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.available == 4


async def test_local_lock_loses_units_returned_by_another_process(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    """Evidence, not a failure: one API replica, but the expiry worker has its own lock."""
    sale_id = await make_sale(units=5)
    api, worker = LocalLockStrategy(race_delay_ms=500), LocalLockStrategy()
    await hold(sessionmaker, worker, sale_id, "a")
    await make_overdue(sessionmaker, sale_id=sale_id)

    buying = asyncio.create_task(hold(sessionmaker, api, sale_id, "b"))
    await asyncio.sleep(0.2)  # the reserve has read the counters and is in its delay
    assert await expire(sessionmaker, worker, sale_id) == 1
    await buying

    report = await report_for(sessionmaker, sale_id)
    assert report.snapshot.available == 3  # 4 are free; the expired unit is lost
    assert statuses(report)["I2"] is CheckStatus.FAIL
    assert statuses(report)["I5"] is CheckStatus.FAIL
