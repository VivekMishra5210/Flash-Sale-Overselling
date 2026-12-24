"""`redis_lua` under load, through the services, with two API instances and two persisters.

The forced overlaps of the other files hold a row lock in Postgres; here nothing waits for one. A
script in Redis runs alone, so what needs proof is the path around it: retries, Postgres following
in order, and payments across both stores."""

import asyncio
import random
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from redis.asyncio import Redis

from app.core.errors import AppError
from app.services.invariants import InvariantReport, check_sale
from app.services.orders import fail_unpaid_orders
from app.services.sales import reset_sale
from app.services.stream import lock_persister, persist_next
from app.strategies.atomic import AtomicStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from app.strategies.redis_stock import EventStream
from tests.concurrency.helpers import (
    Sessions,
    attempt,
    expire,
    hold,
    release,
    sale_status,
    wait_until_blocked,
)
from tests.concurrency.test_webhooks import CONFIRMED, deliver, ordered
from tests.conftest import SaleFactory
from tests.integration.test_redis_lua import state, warm
from tests.payments import captured, order_state


@pytest.fixture
def replicas(redis: Redis) -> list[RedisLuaStrategy]:
    return [
        RedisLuaStrategy(redis, key_retention=timedelta(hours=24), require_persistence=False)
        for _ in range(2)
    ]


@pytest.fixture(autouse=True)
async def persisters(sessionmaker: Sessions, redis: Redis) -> AsyncIterator[None]:
    async def run() -> None:
        while True:
            async with sessionmaker() as session:
                if not await persist_next(session, EventStream(redis), 20):
                    await asyncio.sleep(0.005)

    tasks = [asyncio.create_task(run()) for _ in range(2)]
    yield
    assert not any(task.done() for task in tasks)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def epochs(redis: Redis) -> list[str]:
    return [str(epoch) for epoch in await redis.hkeys("fg:epochs")]


async def settled(
    sessions: Sessions, strategy: RedisLuaStrategy, sale_id: uuid.UUID
) -> InvariantReport:
    async with asyncio.timeout(10):
        while (await state(sessions, strategy, sale_id)).waiting_events:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    async with sessions() as session:
        report = await check_sale(session, sale_id, strategy)
    assert report is not None
    assert report.ok, report.checks
    assert [check.id for check in report.checks][-1] == "R1"
    return report


async def test_many_buyers_never_oversell(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy]
) -> None:
    sale_id = await make_sale(units=10)
    await warm(sessionmaker, replicas[0], sale_id)
    outcomes = await asyncio.gather(
        *(attempt(sessionmaker, replicas[i % 2], sale_id, f"c{i}") for i in range(200))
    )
    assert (outcomes.count("RESERVED"), outcomes.count("SOLD_OUT")) == (10, 190)
    report = await settled(sessionmaker, replicas[0], sale_id)
    assert (report.snapshot.held_units, report.snapshot.stored_successes) == (10, 10)
    assert await sale_status(sessionmaker, sale_id) == "SOLD_OUT"


async def test_limits_and_quantities_and_retries_under_load(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy]
) -> None:
    """30 different requests, each sent four times at once and to both instances."""
    sale_id = await make_sale(units=16, per_customer_limit=3)
    await warm(sessionmaker, replicas[0], sale_id)
    sent = [(f"c{i % 10}", f"k{i // 10}", i % 3 + 1) for i in range(30)] * 4
    outcomes = await asyncio.gather(
        *(
            attempt(sessionmaker, replicas[i % 2], sale_id, customer, quantity, key)
            for i, (customer, key, quantity) in enumerate(sent)
        )
    )
    answers: dict[tuple[str, str, int], set[str]] = {}
    for request, outcome in zip(sent, outcomes, strict=True):
        if outcome != "REQUEST_IN_PROGRESS":  # not final
            answers.setdefault(request, set()).add(outcome)
    assert len(answers) == 30
    assert all(len(different) == 1 for different in answers.values()), answers
    report = await settled(sessionmaker, replicas[0], sale_id)
    assert report.snapshot.reservations == list(answers.values()).count({"RESERVED"}) > 0


async def test_payments_retries_and_releases_at_once(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy]
) -> None:
    for number in range(8):
        sale_id = await make_sale(units=2)
        await warm(sessionmaker, replicas[0], sale_id)
        hold_id, order = await ordered(sessionmaker, replicas[0], sale_id)
        if number % 2:  # the payment is late, and still everyone wants to help
            await release(sessionmaker, replicas[1], hold_id, "a")
        event = captured(order, f"pay_{sale_id}", f"evt_{sale_id}")
        results = await asyncio.gather(
            *(deliver(sessionmaker, replicas[i % 2], event) for i in range(4)),
            release(sessionmaker, replicas[1], hold_id, "a"),
            return_exceptions=True,
        )
        assert results[:4] == [None] * 4, results
        assert results[4] is None or isinstance(results[4], AppError), results
        assert await order_state(sessionmaker, order) == CONFIRMED
        report = await settled(sessionmaker, replicas[0], sale_id)
        assert (report.snapshot.available, report.snapshot.sold) == (1, 1)


async def test_late_payment_competes_with_a_new_buyer_for_the_last_unit(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy]
) -> None:
    for _ in range(8):
        sale_id = await make_sale(units=1)
        await warm(sessionmaker, replicas[0], sale_id)
        hold_id, order = await ordered(sessionmaker, replicas[0], sale_id)
        await release(sessionmaker, replicas[0], hold_id, "a")
        _, bob = await asyncio.gather(
            deliver(sessionmaker, replicas[0], captured(order)),
            attempt(sessionmaker, replicas[1], sale_id, "b"),
        )
        found = await order_state(sessionmaker, order)
        if bob == "RESERVED":
            assert (found.order, found.reasons) == ("REFUND_REQUIRED", ["sold_out"])
        else:
            assert found == CONFIRMED
        report = await settled(sessionmaker, replicas[0], sale_id)
        assert report.snapshot.available == 0


async def test_everything_at_once_without_deadlocks(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy], redis: Redis
) -> None:
    """Buyers of three sales reserve, pay twice, release or let the hold run out. Expiry, order
    closing and the persisters work on the same rows meanwhile."""
    sale_ids = [await make_sale(units=5, per_customer_limit=50) for _ in range(3)]
    for sale_id in sale_ids:
        await warm(sessionmaker, replicas[0], sale_id)
    for epoch in await epochs(redis):
        await redis.hset(f"fg:{epoch}:sale", "hold_ttl_ms", "1000")
    problems: list[str] = []
    paid: list[str] = []
    buying = True

    async def buyer(number: int) -> None:
        rng = random.Random(number)
        strategy = replicas[number % 2]
        for _ in range(4):
            try:
                hold_id, order = await ordered(sessionmaker, strategy, rng.choice(sale_ids))
            except AppError as exc:
                if exc.code not in ("SOLD_OUT", "HOLD_EXPIRED"):
                    problems.append(exc.code)
                await asyncio.sleep(rng.uniform(0, 0.1))
                continue
            await asyncio.sleep(rng.uniform(0, 1.3))
            try:
                if rng.random() < 0.3:
                    await release(sessionmaker, strategy, hold_id, "a")
                else:
                    event = captured(order)
                    paid.append(order)
                    await asyncio.gather(
                        deliver(sessionmaker, replicas[0], event),
                        deliver(sessionmaker, replicas[1], event),
                    )
            except AppError as exc:
                if exc.code != "RESERVATION_NOT_RELEASABLE":
                    problems.append(exc.code)
            except Exception as exc:
                problems.append(repr(exc))

    async def cleaner() -> None:
        while buying:
            try:
                for sale_id in sale_ids:
                    await expire(sessionmaker, replicas[0], sale_id, limit=5)
                async with sessionmaker() as session, session.begin():
                    await fail_unpaid_orders(session, replicas[0], 5)
            except Exception as exc:
                problems.append(repr(exc))
            await asyncio.sleep(0.005)

    cleaners = [asyncio.create_task(cleaner()) for _ in range(2)]
    await asyncio.gather(*(buyer(n) for n in range(25)))
    buying = False
    await asyncio.gather(*cleaners)
    assert problems == []
    assert len(paid) >= 5  # it really was busy
    for order in paid:
        assert (await order_state(sessionmaker, order)).order in ("PAID", "REFUND_REQUIRED")
    for sale_id in sale_ids:
        await settled(sessionmaker, replicas[0], sale_id)


async def test_reset_starts_again_with_full_stock_and_nothing_from_before(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy], redis: Redis
) -> None:
    strategy = replicas[0]
    sale_id = await make_sale(units=5, per_customer_limit=5)

    async def reset(with_strategy: RedisLuaStrategy | AtomicStrategy) -> None:
        async with sessionmaker() as session:
            await reset_sale(session, with_strategy, sale_id)

    await reset(strategy)  # also what gives a seeded sale its stock in Redis
    old = await hold(sessionmaker, strategy, sale_id, "a")
    await attempt(sessionmaker, strategy, sale_id, "b")
    await reset(strategy)  # perhaps before the persisters have seen the two holds
    report = await settled(sessionmaker, strategy, sale_id)
    assert (report.snapshot.available, report.snapshot.reservations) == (5, 0)
    assert len(await epochs(redis)) == 1
    with pytest.raises(AppError):
        await release(sessionmaker, strategy, old, "a")
    assert await attempt(sessionmaker, strategy, sale_id, "a") == "RESERVED"
    await settled(sessionmaker, strategy, sale_id)

    await reset(AtomicStrategy())  # now Postgres owns the stock
    assert await attempt(sessionmaker, AtomicStrategy(), sale_id, "a") == "RESERVED"
    assert await attempt(sessionmaker, strategy, sale_id, "b") == "STOCK_UNAVAILABLE"
    async with sessionmaker() as session:
        found = await check_sale(session, sale_id, AtomicStrategy())
    assert found is not None
    assert found.ok, found.checks


async def test_reset_waits_for_a_persister_that_is_writing(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy]
) -> None:
    """Otherwise its counters, computed for the old stock, could land on the new one."""
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, replicas[0], sale_id)

    async def reset() -> None:
        async with sessionmaker() as session:
            await reset_sale(session, replicas[0], sale_id)

    async with sessionmaker() as persister, persister.begin():
        await lock_persister(persister)
        resetting = asyncio.create_task(reset())
        await wait_until_blocked(sessionmaker)
        assert not resetting.done()
    await asyncio.wait_for(resetting, timeout=5)
    await settled(sessionmaker, replicas[0], sale_id)


async def test_the_report_fails_while_redis_and_postgres_differ(
    sessionmaker: Sessions, make_sale: SaleFactory, replicas: list[RedisLuaStrategy], redis: Redis
) -> None:
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, replicas[0], sale_id)
    await settled(sessionmaker, replicas[0], sale_id)
    (epoch,) = await epochs(redis)
    for damage in ("wrong counter", "no keys"):
        if damage == "wrong counter":
            await redis.hincrby(f"fg:{epoch}:sale", "available", 1)
        else:
            await redis.delete(f"fg:{epoch}:sale")
        async with sessionmaker() as session:
            report = await check_sale(session, sale_id, replicas[0])
        assert report is not None
        assert [check.id for check in report.checks if check.status == "fail"] == ["R1"], damage
