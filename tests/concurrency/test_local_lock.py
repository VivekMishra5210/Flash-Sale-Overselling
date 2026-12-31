"""`local_lock`: correct inside one process, useless across processes."""

import asyncio
import uuid

from sqlalchemy import event

from app.services.invariants import CheckStatus
from app.services.reservations import create_reservation
from app.strategies.local_lock import LocalLockStrategy
from tests.concurrency.helpers import Sessions, attempt, report_for, statuses
from tests.conftest import SaleFactory


async def test_lock_is_held_until_after_the_commit(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    """A single buyer, so a locked lock can only be this buyer's own."""
    sale_id = await make_sale()
    strategy = LocalLockStrategy()
    locked_after_commit: list[bool] = []

    def record(_: object) -> None:
        lock = strategy._locks.get(sale_id)
        locked_after_commit.append(lock is not None and lock.locked())

    async with sessionmaker() as session:
        event.listen(session.sync_session, "after_commit", record)  # runs once COMMIT has returned
        await create_reservation(
            session, strategy, sale_id=sale_id, customer_id="a", quantity=1, idempotency_key="k"
        )

    assert locked_after_commit == [True]
    assert sale_id not in strategy._locks  # released and dropped afterwards


async def test_unknown_sales_leave_no_locks_behind(sessionmaker: Sessions) -> None:
    strategy = LocalLockStrategy()
    for _ in range(3):
        assert await attempt(sessionmaker, strategy, uuid.uuid4(), "a") == "SALE_NOT_FOUND"
    assert len(strategy._locks) == 0


async def test_two_processes_oversell(sessionmaker: Sessions, make_sale: SaleFactory) -> None:
    """Evidence, not a failure. Two instances have separate locks, like two API replicas (the real
    run with three containers is in benchmark/scale.py)."""
    sale_id = await make_sale(units=1)
    replicas = [LocalLockStrategy(race_delay_ms=300), LocalLockStrategy(race_delay_ms=300)]
    outcomes = await asyncio.gather(
        *(attempt(sessionmaker, replicas[i % 2], sale_id, f"c{i}") for i in range(6))
    )
    assert outcomes.count("RESERVED") == 2  # one per replica
    report = await report_for(sessionmaker, sale_id)
    assert report.snapshot.oversold_units == 1
    assert statuses(report)["I1"] is CheckStatus.FAIL
