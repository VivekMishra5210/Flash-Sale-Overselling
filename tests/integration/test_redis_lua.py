"""The `redis_lua` strategy where it meets Postgres. The scripts have their own tests in
test_redis_stock.py."""

import uuid
from datetime import timedelta

import pytest
from redis.asyncio import Redis
from sqlalchemy import insert, select, update

from app.config import Settings
from app.db.models import (
    IdempotencyKey,
    IdempotencyStatus,
    InventoryLedger,
    LedgerEvent,
    Reservation,
    Sale,
    SaleStatus,
)
from app.db.redis import UnsafeRedisSettings, create_redis
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import (
    CustomerLimitReached,
    InventoryStrategy,
    RedisState,
    ReserveCommand,
    Reserved,
    StockUnavailable,
)
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.pessimistic import PessimisticStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from tests.concurrency.helpers import Sessions, attempt, command_for
from tests.conftest import SaleFactory


async def warm(sessions: Sessions, strategy: InventoryStrategy, sale_id: uuid.UUID) -> None:
    async with sessions() as session, session.begin():
        await strategy.warm(session, sale_id)


async def state(sessions: Sessions, strategy: RedisLuaStrategy, sale_id: uuid.UUID) -> RedisState:
    async with sessions() as session:
        found = await strategy.redis_state(session, sale_id)
    assert found is not None
    return found


async def take(
    sessions: Sessions, strategy: RedisLuaStrategy, sale_id: uuid.UUID, customer: str = "a"
) -> ReserveCommand:
    command = await command_for(sessions, sale_id, customer)
    async with sessions() as session:
        assert isinstance(await strategy.reserve(session, command), Reserved)
    return command


async def make_overdue(redis: Redis, command: ReserveCommand) -> None:
    reservation_id = str(command.reservation_id)
    await redis.hset(f"fg:reservation:{reservation_id}", "expires_at_ms", "1000")
    await redis.zadd(f"fg:{command.stock_epoch}:holds", {reservation_id: 1000})
    await redis.zadd(
        f"fg:{command.stock_epoch}:customer:{command.customer_id}", {reservation_id: 1000}
    )


async def test_warming_again_never_refills_a_sale(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, redis_lua, sale_id)
    await take(sessionmaker, redis_lua, sale_id)
    await warm(sessionmaker, redis_lua, sale_id)
    assert await state(sessionmaker, redis_lua, sale_id) == RedisState(4, 1, 0, waiting_events=1)


@pytest.mark.parametrize("trace", ["reservation", "ledger", "key in progress", "key with a 201"])
async def test_a_sale_that_lost_its_redis_keys_is_not_refilled(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    trace: str,
) -> None:
    """Each trace alone is enough. A key in progress may be all that is left of a reservation whose
    event was lost together with the stock."""
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, redis_lua, sale_id)
    command = await command_for(sessionmaker, sale_id, "a")
    owner = {"tenant_id": command.tenant_id, "sale_id": sale_id}
    async with sessionmaker() as session, session.begin():
        if trace == "reservation":
            await session.execute(
                insert(Reservation).values(
                    **owner,
                    id=command.reservation_id,
                    customer_id="a",
                    quantity=1,
                    status="HELD",
                    expires_at=command.expires_at,
                )
            )
        elif trace == "ledger":
            await session.execute(
                insert(InventoryLedger).values(
                    **owner,
                    event_type=LedgerEvent.ADJUSTED,
                    delta_available=0,
                    delta_held=0,
                    delta_sold=0,
                )
            )
        else:
            running = trace == "key in progress"
            await session.execute(
                insert(IdempotencyKey).values(
                    **owner,
                    customer_id="a",
                    key="k",
                    request_hash="h",
                    status=IdempotencyStatus.IN_PROGRESS
                    if running
                    else IdempotencyStatus.COMPLETED,
                    locked_until=command.expires_at if running else None,
                    response_code=None if running else 201,
                )
            )
    await redis.flushdb()

    with pytest.raises(StockUnavailable):
        await warm(sessionmaker, redis_lua, sale_id)
    assert await redis.dbsize() == 0
    async with sessionmaker() as session:
        with pytest.raises(StockUnavailable):
            await redis_lua.reserve(session, command)


async def test_an_untouched_sale_can_be_warmed_after_redis_lost_it(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(units=5, status=SaleStatus.SCHEDULED, starts_in_s=30)
    await warm(sessionmaker, redis_lua, sale_id)
    await redis.flushdb()
    await warm(sessionmaker, redis_lua, sale_id)
    assert await state(sessionmaker, redis_lua, sale_id) == RedisState(5, 0, 0, waiting_events=0)


async def test_without_its_keys_a_live_sale_is_unavailable_and_not_sold_out(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale()
    never_warmed = await command_for(sessionmaker, sale_id, "a")
    await warm(sessionmaker, redis_lua, sale_id)
    warmed = await command_for(sessionmaker, sale_id, "a")
    assert warmed.stock_epoch is not None
    await redis.flushdb()
    async with sessionmaker() as session:
        for command in (never_warmed, warmed):
            with pytest.raises(StockUnavailable) as raised:
                await redis_lua.reserve(session, command)
            assert (raised.value.status, raised.value.extensions) == (503, {"retryable": True})
    with pytest.raises(StockUnavailable):
        await redis_lua.is_sold_out(warmed.stock_epoch)


async def test_own_overdue_holds_do_not_count_before_the_worker_ran(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(per_customer_limit=1)
    await warm(sessionmaker, redis_lua, sale_id)
    old = await take(sessionmaker, redis_lua, sale_id)
    async with sessionmaker() as session:
        second = await command_for(sessionmaker, sale_id, "a")
        assert await redis_lua.reserve(session, second) == CustomerLimitReached()
    await make_overdue(redis, old)
    await take(sessionmaker, redis_lua, sale_id)
    assert (await state(sessionmaker, redis_lua, sale_id)).held == 1


async def test_only_redis_lua_ends_its_holds(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    """A worker or an API started with the wrong strategy sees an overdue HELD row in Postgres."""
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, redis_lua, sale_id)
    command = await take(sessionmaker, redis_lua, sale_id)
    async with sessionmaker() as session, session.begin():
        await redis_lua.persist_hold(session, command.reservation_id)

    async def row() -> str:
        async with sessionmaker() as session:
            return str(
                await session.scalar(
                    select(Reservation.status).where(Reservation.id == command.reservation_id)
                )
            )

    assert await row() == "HELD"
    others = (PessimisticStrategy(), AtomicStrategy(), OptimisticStrategy(3, 0))
    for deadline_passed in (False, True):
        if deadline_passed:
            async with sessionmaker() as session, session.begin():
                await session.execute(
                    update(Reservation)
                    .where(Reservation.id == command.reservation_id)
                    .values(expires_at=command.expires_at - timedelta(hours=1))
                )
        for wrong in others:
            async with sessionmaker() as session, session.begin():
                assert sale_id not in await wrong.sales_with_due_holds(session)
                assert await wrong.expire_due(session, sale_id, 10) == 0
                assert await wrong.expire_hold(session, command.reservation_id) is False
                assert await wrong.release(session, command.reservation_id) is False
                assert await wrong.commit_sale(session, command.reservation_id) is False
            # Nor may it sell from the counters in Postgres, which can be behind.
            assert await attempt(sessionmaker, wrong, sale_id, "b") == "STOCK_UNAVAILABLE"
    assert await row() == "HELD"

    await make_overdue(redis, command)
    async with sessionmaker() as session, session.begin():
        assert await redis_lua.sales_with_due_holds(session) == [sale_id]
        assert await redis_lua.expire_due(session, sale_id, 10) == 1
        await redis_lua.persist_hold(session, command.reservation_id)
    assert await row() == "EXPIRED"


async def test_a_copy_never_moves_a_row_backwards_or_confirms_it(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(per_customer_limit=5)
    await warm(sessionmaker, redis_lua, sale_id)
    released, sold = [await take(sessionmaker, redis_lua, sale_id) for _ in range(2)]

    async def copy_and_read(command: ReserveCommand) -> str:
        async with sessionmaker() as session, session.begin():
            await redis_lua.persist_hold(session, command.reservation_id)
            found = select(Reservation.status).where(Reservation.id == command.reservation_id)
            return (await session.execute(found)).scalar_one()

    assert await copy_and_read(released) == "HELD"
    async with sessionmaker() as session, session.begin():
        assert await redis_lua.release(session, released.reservation_id)
    assert await copy_and_read(released) == "RELEASED"
    await redis.hset(f"fg:reservation:{released.reservation_id}", "status", "HELD")  # an old read
    assert await copy_and_read(released) == "RELEASED"

    # Sold in Redis, but the payment is not recorded: Postgres must not claim that it is.
    async with sessionmaker() as session:
        assert await redis_lua.commit_sale(session, sold.reservation_id)
        await session.rollback()
    assert await copy_and_read(sold) == "HELD"
    assert await redis_lua.sold_in_redis([sold.reservation_id, released.reservation_id]) == {
        sold.reservation_id
    }


async def test_a_hold_from_before_a_new_epoch_is_not_copied(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale()
    await warm(sessionmaker, redis_lua, sale_id)
    old = await take(sessionmaker, redis_lua, sale_id)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.id == sale_id).values(stock_epoch=uuid.uuid4())
        )
        await redis_lua.persist_hold(session, old.reservation_id)
        count = select(Reservation.id).where(Reservation.sale_id == sale_id)
        assert (await session.scalars(count)).all() == []


async def test_redis_must_be_safe_before_it_owns_stock(redis: Redis, settings: Settings) -> None:
    def strict(client: Redis) -> RedisLuaStrategy:
        return RedisLuaStrategy(client, key_retention=timedelta(hours=24), require_persistence=True)

    before = (await redis.config_get("appendonly"))["appendonly"]
    await redis.config_set("appendonly", "no")
    try:
        with pytest.raises(UnsafeRedisSettings):
            await strict(redis).start()
        with pytest.raises(StockUnavailable):  # also if it was started before the change
            await strict(redis).is_sold_out(uuid.uuid4())
    finally:
        await redis.config_set("appendonly", str(before))
    # A Redis that is down does not stop the API, which also serves everything else.
    dead = create_redis("redis://127.0.0.1:1/0")
    await strict(dead).start()
    with pytest.raises(StockUnavailable):
        await strict(dead).is_sold_out(uuid.uuid4())
    await dead.aclose()


async def test_finished_reservations_outlive_every_key_that_could_be_repeated(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis
) -> None:
    """A key saved in the last second of the sale can come back until the retention ends."""
    retention = timedelta(hours=30)
    strategy = RedisLuaStrategy(redis, key_retention=retention, require_persistence=False)
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, strategy, sale_id)
    command = await take(sessionmaker, strategy, sale_id)
    async with sessionmaker() as session:
        assert await strategy.release(session, command.reservation_id)
        ends_at = (
            await session.execute(select(Sale.ends_at).where(Sale.id == sale_id))
        ).scalar_one()
    for key in (f"fg:reservation:{command.reservation_id}", f"fg:{command.stock_epoch}:sale"):
        assert await redis.expiretime(key) >= (ends_at + retention + timedelta(hours=1)).timestamp()
