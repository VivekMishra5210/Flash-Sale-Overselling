"""The stream persister: every event counts once, in order, whoever dies when."""

import asyncio
import random
import uuid

import pytest
from redis.asyncio import Redis
from sqlalchemy import func, select, text
from sqlalchemy.exc import DBAPIError

from app.db.models import Inventory, InventoryLedger, Reservation, SaleStatus
from app.services import stream as stream_service
from app.services.stream import PERSISTER_LOCK, persist_next
from app.strategies.base import ReserveCommand, Reserved
from app.strategies.redis_lua import RedisLuaStrategy
from app.strategies.redis_stock import EVENTS, EventStream
from tests.concurrency.helpers import Sessions, command_for, report_for, sale_status
from tests.conftest import SaleFactory
from tests.integration.test_redis_lua import make_overdue, state, take, warm


@pytest.fixture
def events(redis: Redis) -> EventStream:
    return EventStream(redis)


async def persist(sessions: Sessions, events: EventStream, limit: int = 500) -> int:
    async with sessions() as session:
        return await persist_next(session, events, limit)


async def drain(sessions: Sessions, events: EventStream, limit: int = 500) -> None:
    while await persist(sessions, events, limit):
        pass


async def end(sessions: Sessions, strategy: RedisLuaStrategy, command: ReserveCommand) -> None:
    async with sessions() as session:
        assert await strategy.release(session, command.reservation_id)


async def assert_equal(
    sessions: Sessions, strategy: RedisLuaStrategy, sale_id: uuid.UUID
) -> tuple[int, int, int]:
    """Drained: Postgres has exactly what Redis has, and all invariants hold."""
    found = await state(sessions, strategy, sale_id)
    report = await report_for(sessions, sale_id)
    s = report.snapshot
    assert found.waiting_events == 0
    assert (s.available, s.held, s.sold) == (found.available, found.held, found.sold)
    assert report.ok, report.checks
    return s.available, s.held, s.sold


async def test_postgres_follows_redis(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    events: EventStream,
) -> None:
    sale_id = await make_sale(units=3)
    await warm(sessionmaker, redis_lua, sale_id)
    holds = [await take(sessionmaker, redis_lua, sale_id, f"c{i}") for i in range(3)]
    before = await report_for(sessionmaker, sale_id)
    assert (before.snapshot.available, before.snapshot.reservations) == (3, 0)  # not there yet
    assert before.ok

    await drain(sessionmaker, events)
    assert await assert_equal(sessionmaker, redis_lua, sale_id) == (0, 3, 0)
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.SOLD_OUT

    await end(sessionmaker, redis_lua, holds[0])
    await make_overdue(redis, holds[1])
    async with sessionmaker() as session:
        assert await redis_lua.expire_due(session, sale_id, 10) == 1
    await drain(sessionmaker, events)
    assert await assert_equal(sessionmaker, redis_lua, sale_id) == (2, 1, 0)
    assert await sale_status(sessionmaker, sale_id) == SaleStatus.LIVE
    assert await redis.xlen(EVENTS) == 1  # applied entries are gone; the last one marks the place


@pytest.mark.parametrize("dies", ["before the commit", "between commit and acknowledgement"])
async def test_a_batch_that_is_read_again_counts_once(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
    events: EventStream,
    monkeypatch: pytest.MonkeyPatch,
    dies: str,
) -> None:
    sale_id = await make_sale(units=5, per_customer_limit=5)
    await warm(sessionmaker, redis_lua, sale_id)
    holds = [await take(sessionmaker, redis_lua, sale_id) for _ in range(4)]
    await end(sessionmaker, redis_lua, holds[0])

    class Killed(BaseException):
        pass

    async def die(*_: object) -> None:
        raise Killed

    if dies == "before the commit":
        monkeypatch.setattr(stream_service, "change_sale_status", die)
    else:
        monkeypatch.setattr(events, "acknowledge", die)
    with pytest.raises(Killed):
        await persist(sessionmaker, events)
    monkeypatch.undo()
    left = (await report_for(sessionmaker, sale_id)).snapshot.available
    assert left == (5 if dies == "before the commit" else 2)
    assert (await state(sessionmaker, redis_lua, sale_id)).waiting_events == 5  # nothing is lost

    # New events must not overtake the old ones.
    await end(sessionmaker, redis_lua, holds[1])
    assert await persist(sessionmaker, events) == 5
    await drain(sessionmaker, events)
    assert await assert_equal(sessionmaker, redis_lua, sale_id) == (3, 2, 0)


async def test_only_one_persister_works_at_a_time(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy, events: EventStream
) -> None:
    sale_id = await make_sale(units=5, per_customer_limit=5)
    await warm(sessionmaker, redis_lua, sale_id)
    await take(sessionmaker, redis_lua, sale_id)
    async with sessionmaker() as other, other.begin():
        await stream_service.lock_persister(other)
        assert await persist(sessionmaker, events) == 0
    assert await persist(sessionmaker, events) == 1


async def test_a_persister_that_was_replaced_cannot_write_any_more(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
    events: EventStream,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first one is paused after it has read a batch; Postgres drops its connection, as after a
    network failure; a second one takes over. Then the first one wakes up."""
    sale_id = await make_sale(units=5, per_customer_limit=5)
    await warm(sessionmaker, redis_lua, sale_id)
    for _ in range(3):
        await take(sessionmaker, redis_lua, sale_id)
    paused, wake_up = asyncio.Event(), asyncio.Event()
    real_read = events.read

    async def read_then_pause(limit: int) -> list[tuple[str, dict[str, str]]]:
        entries = await real_read(limit)
        paused.set()
        await wake_up.wait()
        return entries

    monkeypatch.setattr(events, "read", read_then_pause)
    first = asyncio.create_task(persist(sessionmaker, events))
    await paused.wait()
    monkeypatch.undo()
    assert await persist(sessionmaker, events) == 0  # still locked out
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text(
                "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' "
                "AND objid = :lock AND granted AND database = "
                "(SELECT oid FROM pg_database WHERE datname = current_database())"
            ),
            {"lock": PERSISTER_LOCK},
        )
    async with asyncio.timeout(5):
        while await persist(sessionmaker, events) == 0:  # noqa: ASYNC110 (Postgres frees the lock)
            await asyncio.sleep(0.01)
    await take(sessionmaker, redis_lua, sale_id)
    wake_up.set()
    with pytest.raises(DBAPIError):
        await first
    await drain(sessionmaker, events)
    assert await assert_equal(sessionmaker, redis_lua, sale_id) == (1, 4, 0)


async def test_a_row_copied_before_its_event_is_counted_once(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy, events: EventStream
) -> None:
    """Checkout cannot wait for the persister. Here it is even ahead of the release that made the
    unit free, so moving the counters with the copy would take `available` below zero."""
    sale_id = await make_sale(units=1)
    await warm(sessionmaker, redis_lua, sale_id)
    await end(sessionmaker, redis_lua, await take(sessionmaker, redis_lua, sale_id, "a"))
    second = await take(sessionmaker, redis_lua, sale_id, "b")
    async with sessionmaker() as session, session.begin():
        await redis_lua.persist_hold(session, second.reservation_id)
    for _ in range(3):  # one event at a time: every state in between must be possible
        assert await persist(sessionmaker, events, limit=1) == 1
        async with sessionmaker() as session:
            row = (
                await session.execute(select(Inventory).where(Inventory.sale_id == sale_id))
            ).scalar_one()
            assert min(row.available, row.held) >= 0
            assert row.available + row.held + row.sold == 1
    assert await assert_equal(sessionmaker, redis_lua, sale_id) == (0, 1, 0)


async def test_events_from_before_a_new_epoch_are_ignored(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    events: EventStream,
    redis_lua: RedisLuaStrategy,
) -> None:
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, redis_lua, sale_id)
    await take(sessionmaker, redis_lua, sale_id)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text("UPDATE sales SET stock_epoch = gen_random_uuid() WHERE id = :id"), {"id": sale_id}
        )
    assert await persist(sessionmaker, events) == 1
    snapshot = (await report_for(sessionmaker, sale_id)).snapshot
    assert (snapshot.available, snapshot.reservations) == (5, 0)
    assert await events.waiting() == 0


async def test_several_persisters_during_a_busy_sale(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
) -> None:
    """Few units that change hands often, so the order of events matters. Three persisters with
    small batches; checkouts copy rows ahead of them."""
    sale_ids = [await make_sale(units=4, per_customer_limit=2) for _ in range(2)]
    for sale_id in sale_ids:
        await warm(sessionmaker, redis_lua, sale_id)
    busy = True
    taken = 0

    async def buyer(number: int) -> None:
        nonlocal taken
        rng = random.Random(number)
        for turn in range(15):
            command = await command_for(sessionmaker, sale_ids[turn % 2], f"c{number}")
            async with sessionmaker() as session:
                if not isinstance(await redis_lua.reserve(session, command), Reserved):
                    await asyncio.sleep(rng.uniform(0, 0.01))
                    continue
                taken += 1
                if rng.random() < 0.5:
                    async with session.begin():
                        await redis_lua.persist_hold(session, command.reservation_id)
                await redis_lua.release(session, command.reservation_id)

    async def persister() -> None:
        while busy:
            if not await persist(sessionmaker, EventStream(redis), limit=7):
                await asyncio.sleep(0.002)

    persisters = [asyncio.create_task(persister()) for _ in range(3)]
    await asyncio.gather(*(buyer(n) for n in range(15)))
    busy = False
    await asyncio.gather(*persisters)
    await drain(sessionmaker, EventStream(redis))
    for sale_id in sale_ids:
        assert await assert_equal(sessionmaker, redis_lua, sale_id) == (4, 0, 0)
    async with sessionmaker() as session:
        rows = await session.scalar(
            select(func.count())
            .select_from(InventoryLedger)
            .join(Reservation, Reservation.id == InventoryLedger.reservation_id)
            .where(InventoryLedger.sale_id.in_(sale_ids))
        )
    assert rows == 2 * taken > 100
