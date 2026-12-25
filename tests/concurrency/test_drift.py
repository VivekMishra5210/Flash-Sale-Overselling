"""Lag is not drift, and drift is not lag. Nothing is repaired here."""

import asyncio
import itertools
import random
import uuid
from typing import Any

import pytest
from redis.asyncio import Redis
from sqlalchemy import select

from app.db.models import DriftAction, DriftKind, DriftReport, Sale, StreamPosition
from app.services.drift import (
    Drift,
    compare_counters,
    compare_reservations,
    read_postgres_stock,
    report,
)
from app.services.stream import persist_next
from app.strategies.atomic import AtomicStrategy
from app.strategies.naive import NaiveStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from app.strategies.redis_stock import entry_order
from tests.concurrency.helpers import Sessions, attempt, hold, release, report_for
from tests.conftest import SaleFactory
from tests.integration.test_redis_lua import make_overdue, state, take, warm


async def counters_drift(
    sessions: Sessions, strategy: RedisLuaStrategy, sale_id: uuid.UUID
) -> Drift | None:
    async with sessions() as session:
        return await compare_counters(session, strategy.stock, strategy.stream, sale_id)


async def reservations_drift(
    sessions: Sessions, strategy: RedisLuaStrategy, sale_id: uuid.UUID, *, force: bool = True
) -> Drift | None:
    async with sessions() as session:
        return await compare_reservations(session, strategy.stock, sale_id, force=force)


async def persist(sessions: Sessions, strategy: RedisLuaStrategy, limit: int = 500) -> int:
    async with sessions() as session:
        return await persist_next(session, strategy.stream, limit)


async def test_a_busy_sale_with_a_slow_persister_never_looks_like_drift(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    """Units change hands all the time and Postgres is always behind. Every single check must come
    out exactly even; there is no tolerance that could hide a mistake."""
    sale_id, other_sale = [await make_sale(units=8, per_customer_limit=3) for _ in range(2)]
    for each in (sale_id, other_sale):  # the other one's events are in the same stream
        await warm(sessionmaker, redis_lua, each)
    busy = True
    checks_behind = 0

    async def buyer(number: int) -> None:
        rng = random.Random(number)
        for turn in itertools.count():
            if turn >= 14 and checks_behind > 20:  # a loaded machine checks less often
                return
            where = sale_id if turn % 3 else other_sale
            if await attempt(sessionmaker, redis_lua, where, f"c{number}", key=f"k{turn}") != (
                "RESERVED"
            ):
                continue
            async with sessionmaker() as session:
                epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == where))
            mine: Any = await redis.zrange(f"fg:{epoch}:customer:c{number}", 0, 0)
            if not mine:
                continue
            async with sessionmaker() as session, session.begin():
                if rng.random() < 0.5:
                    await redis_lua.persist_hold(session, uuid.UUID(mine[0]))
            if rng.random() < 0.8:
                await release(sessionmaker, redis_lua, uuid.UUID(mine[0]), f"c{number}")

    async def slow_persister() -> None:
        while busy:
            await persist(sessionmaker, redis_lua, limit=3)
            await asyncio.sleep(0.005)

    async def checker() -> None:
        nonlocal checks_behind
        while busy:
            behind = await redis_lua.stream.waiting() > 0
            assert await counters_drift(sessionmaker, redis_lua, sale_id) is None
            assert await reservations_drift(sessionmaker, redis_lua, sale_id) is None
            checks_behind += behind

    others = [asyncio.create_task(job()) for job in (slow_persister, checker, checker)]
    try:
        async with asyncio.timeout(60):
            await asyncio.gather(*(buyer(n) for n in range(12)))
    finally:
        busy = False
        await asyncio.gather(*others)
    assert checks_behind > 20
    while await persist(sessionmaker, redis_lua):
        pass
    assert await counters_drift(sessionmaker, redis_lua, sale_id) is None


async def test_every_kind_of_loss_in_redis_is_found_while_postgres_is_behind(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(units=9, per_customer_limit=9)
    await warm(sessionmaker, redis_lua, sale_id)
    first = await take(sessionmaker, redis_lua, sale_id)
    await persist(sessionmaker, redis_lua)
    epoch = first.stock_epoch
    async with sessionmaker() as session:
        position = await session.get(StreamPosition, epoch)
    assert position is not None
    assert entry_order(position.last_entry_id) > (0, 0)
    await take(sessionmaker, redis_lua, sale_id)  # this event stays unapplied
    assert await counters_drift(sessionmaker, redis_lua, sale_id) is None

    # One unit reappears.
    await redis.hincrby(f"fg:{epoch}:sale", "available", 1)
    found = await counters_drift(sessionmaker, redis_lua, sale_id)
    assert found is not None and found.kind is DriftKind.COUNTERS
    assert found.details["events_waiting"] == 1
    assert found.details["expected_in_redis"] == {"available": 7, "held": 2, "sold": 0}
    assert found.details["redis"] == {"available": 8, "held": 2, "sold": 0}
    await redis.hincrby(f"fg:{epoch}:sale", "available", -1)

    # Redis comes back without its last events, which Postgres has applied.
    await persist(sessionmaker, redis_lua)
    stream = await redis.dump("fg:events")
    await redis.delete("fg:events")
    found = await counters_drift(sessionmaker, redis_lua, sale_id)
    assert found is not None and found.kind is DriftKind.REDIS_BEHIND
    assert stream is not None
    await redis.restore("fg:events", 0, stream)
    assert await counters_drift(sessionmaker, redis_lua, sale_id) is None

    await redis.flushdb()
    found = await counters_drift(sessionmaker, redis_lua, sale_id)
    assert found is not None and found.kind is DriftKind.STOCK_MISSING


@pytest.mark.parametrize(
    "lost", ["a hold only its key remembers", "a sale", "an expiry", "a hold Postgres has"]
)
async def test_an_older_state_whose_totals_agree_is_found_by_the_reservations(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    lost: str,
) -> None:
    sale_id = await make_sale(units=9, per_customer_limit=9)
    await warm(sessionmaker, redis_lua, sale_id)
    held = await hold(sessionmaker, redis_lua, sale_id, "a")
    key = f"fg:reservation:{held}"
    if lost != "a hold only its key remembers":
        await persist(sessionmaker, redis_lua)
    if lost == "a sale":
        async with sessionmaker() as session, session.begin():
            assert await redis_lua.commit_sale(session, held)
        await redis.hset(key, "status", "HELD")
    elif lost == "an expiry":
        async with sessionmaker() as session, session.begin():
            assert await redis_lua.release(session, held)
            await redis_lua.persist_hold(session, held)
        await redis.hset(key, "status", "HELD")
    else:
        assert await reservations_drift(sessionmaker, redis_lua, sale_id) is None
        await redis.delete(key)
    found = await reservations_drift(sessionmaker, redis_lua, sale_id)
    assert found is not None and found.kind is DriftKind.RESERVATIONS
    assert (found.details["wrong"], found.details["examples"][0]["id"]) == (1, str(held))


async def test_reservations_are_compared_again_after_a_restart_of_redis(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sale_id = await make_sale(units=9)
    await warm(sessionmaker, redis_lua, sale_id)
    held = await hold(sessionmaker, redis_lua, sale_id, "a")
    assert await reservations_drift(sessionmaker, redis_lua, sale_id, force=False) is None
    await redis.delete(f"fg:reservation:{held}")
    # Compared less than a minute ago, by the same Redis process: not looked at.
    assert await reservations_drift(sessionmaker, redis_lua, sale_id, force=False) is None

    async def another() -> str:
        return "another-process"

    monkeypatch.setattr(redis_lua.stock, "run_id", another)
    assert await reservations_drift(sessionmaker, redis_lua, sale_id, force=False) is not None
    # And as long as the comparison fails, it is not noted as done.
    assert await reservations_drift(sessionmaker, redis_lua, sale_id, force=False) is not None


async def test_an_overdue_hold_that_redis_has_ended_is_lag(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(units=9)
    await warm(sessionmaker, redis_lua, sale_id)
    command = await take(sessionmaker, redis_lua, sale_id)
    await persist(sessionmaker, redis_lua)
    await make_overdue(redis, command)
    async with sessionmaker() as session:
        assert await redis_lua.expire_due(session, sale_id, 10) == 1
    assert (await state(sessionmaker, redis_lua, sale_id)).waiting_events == 1
    assert await counters_drift(sessionmaker, redis_lua, sale_id) is None
    assert await reservations_drift(sessionmaker, redis_lua, sale_id) is None


async def test_postgres_strategies_agree_during_a_burst_and_naive_does_not(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    atomic, naive = [await make_sale(units=10) for _ in range(2)]
    busy = True
    checks = 0

    async def checker() -> None:
        nonlocal checks
        async with sessionmaker() as session:
            while busy:
                assert (await read_postgres_stock(session, atomic)).drift is None
                await session.rollback()
                checks += 1

    checking = asyncio.create_task(checker())
    buying = [attempt(sessionmaker, AtomicStrategy(), atomic, f"c{i}") for i in range(80)]
    slow = NaiveStrategy(race_delay_ms=20)
    buying += [attempt(sessionmaker, slow, naive, f"c{i}") for i in range(80)]
    await asyncio.gather(*buying)
    busy = False
    await checking
    assert checks > 5

    async with sessionmaker() as session, session.begin():
        found = (await read_postgres_stock(session, naive)).drift
        assert found is not None and found.kind is DriftKind.OVERSOLD
        oversold = (await report_for(sessionmaker, naive)).snapshot.oversold_units
        assert found.details["units"] == oversold > 0
        for _ in range(3):
            await report(session, naive, found, DriftAction.REPORTED)
        changed = Drift(found.kind, {**found.details, "units": 1})
        await report(session, naive, changed, DriftAction.REPORTED)
        saved = await session.scalars(
            select(DriftReport.details["units"].as_integer())
            .where(DriftReport.sale_id == naive)
            .order_by(DriftReport.id)
        )
        assert saved.all() == [found.details["units"], 1]  # once per change of the numbers
