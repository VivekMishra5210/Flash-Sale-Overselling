"""Reserving through the service when Redis owns the stock: the same reservation after a crash, and
never a wrong "no" when Redis cannot be asked.

The customer limits are high, so that only the saved reservation id can stop a second unit."""

import asyncio
import uuid
from datetime import timedelta
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.exceptions import TimeoutError as RedisTimeoutError
from sqlalchemy import func, select, update

from app.config import Settings
from app.core.errors import AppError
from app.db.models import IdempotencyKey, Sale, SaleStatus
from app.services import idempotency
from app.services.reservations import CreatedReservation, create_reservation
from app.strategies.base import RedisState, ReserveCommand, ReserveResult
from app.strategies.redis_lua import RedisLuaStrategy
from tests.concurrency.helpers import Sessions, attempt
from tests.conftest import ClientFactory, SaleFactory
from tests.integration.test_redis_lua import state, warm


async def reserve(
    sessions: Sessions, strategy: RedisLuaStrategy, sale_id: uuid.UUID, key: str = "k"
) -> CreatedReservation:
    async with sessions() as session:
        return await create_reservation(
            session, strategy, sale_id=sale_id, customer_id="a", quantity=1, idempotency_key=key
        )


async def let_lease_run_out(sessions: Sessions, sale_id: uuid.UUID) -> None:
    async with sessions() as session, session.begin():
        await session.execute(
            update(IdempotencyKey)
            .where(IdempotencyKey.sale_id == sale_id, IdempotencyKey.locked_until.is_not(None))
            .values(locked_until=func.now() - timedelta(seconds=1))
        )


async def keys(sessions: Sessions, sale_id: uuid.UUID) -> list[str]:
    async with sessions() as session:
        return list(
            await session.scalars(
                select(IdempotencyKey.status).where(IdempotencyKey.sale_id == sale_id)
            )
        )


class Killed(BaseException):
    """The process dies here: no `except Exception` may run."""


async def test_a_retry_after_a_crash_gets_the_same_reservation(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sale_id = await make_sale(units=10, per_customer_limit=10)
    await warm(sessionmaker, redis_lua, sale_id)
    used: list[uuid.UUID] = []
    real_reserve = redis_lua.reserve

    async def then_die(session: Any, command: ReserveCommand) -> ReserveResult:
        used.append(command.reservation_id)
        await real_reserve(session, command)
        raise Killed

    monkeypatch.setattr(redis_lua, "reserve", then_die)
    with pytest.raises(Killed):
        await reserve(sessionmaker, redis_lua, sale_id)
    monkeypatch.undo()
    assert (await state(sessionmaker, redis_lua, sale_id)).held == 1

    with pytest.raises(AppError, match="still being processed"):  # the dead owner's lease
        await reserve(sessionmaker, redis_lua, sale_id)
    await let_lease_run_out(sessionmaker, sale_id)
    first = await reserve(sessionmaker, redis_lua, sale_id)
    again = await reserve(sessionmaker, redis_lua, sale_id)
    assert (first.replayed, again.replayed) == (False, True)
    assert first.reservation == again.reservation
    assert first.reservation.id == used[0]
    assert await state(sessionmaker, redis_lua, sale_id) == RedisState(9, 1, 0, waiting_events=1)


async def test_a_retry_after_a_timeout_gets_the_same_reservation(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Redis did the work, only the answer got lost. Deleting the key here, as checkout does, would
    lose the reservation id, and the retry would take a second unit."""
    sale_id = await make_sale(units=10, per_customer_limit=10)
    await warm(sessionmaker, redis_lua, sale_id)
    real = redis_lua._stock.reserve

    async def answer_lost(*args: Any, **kwargs: Any) -> Any:
        await real(*args, **kwargs)
        raise RedisTimeoutError

    monkeypatch.setattr(redis_lua._stock, "reserve", answer_lost)
    assert await attempt(sessionmaker, redis_lua, sale_id, "a", key="k") == "STOCK_UNAVAILABLE"
    monkeypatch.undo()
    # At once: no need to wait for the lease.
    created = await reserve(sessionmaker, redis_lua, sale_id)
    assert not created.replayed
    assert await state(sessionmaker, redis_lua, sale_id) == RedisState(9, 1, 0, waiting_events=1)


async def test_a_slow_owner_and_its_successor_share_one_reservation(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sale_id = await make_sale(units=10, per_customer_limit=10)
    await warm(sessionmaker, redis_lua, sale_id)
    paused, go_on = asyncio.Event(), asyncio.Event()
    real_reserve = redis_lua.reserve

    async def pause_first(session: Any, command: ReserveCommand) -> ReserveResult:
        if not paused.is_set():
            paused.set()
            await go_on.wait()
        return await real_reserve(session, command)

    monkeypatch.setattr(redis_lua, "reserve", pause_first)
    slow = asyncio.create_task(attempt(sessionmaker, redis_lua, sale_id, "a", key="k"))
    await paused.wait()
    await let_lease_run_out(sessionmaker, sale_id)
    successor = await reserve(sessionmaker, redis_lua, sale_id)
    go_on.set()
    assert await slow == "REQUEST_IN_PROGRESS"  # no longer its key; a retry gets the stored answer
    assert (await reserve(sessionmaker, redis_lua, sale_id)).reservation == successor.reservation
    assert (await state(sessionmaker, redis_lua, sale_id)).held == 1


async def test_a_late_retry_finds_its_finished_reservation(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The first answer was never stored, and the hold has ended long before the retry."""
    sale_id = await make_sale(units=10, per_customer_limit=10)
    await warm(sessionmaker, redis_lua, sale_id)
    real_complete = idempotency.complete_lease

    async def die(*_: Any) -> None:
        raise Killed

    monkeypatch.setattr(idempotency, "complete_lease", die)
    with pytest.raises(Killed):
        await reserve(sessionmaker, redis_lua, sale_id)
    monkeypatch.setattr(idempotency, "complete_lease", real_complete)
    async with sessionmaker() as session:
        saved = await session.scalar(
            select(IdempotencyKey.reservation_id).where(IdempotencyKey.sale_id == sale_id)
        )
        assert saved is not None
        await session.rollback()
        assert await redis_lua.release(session, saved)
    await let_lease_run_out(sessionmaker, sale_id)
    assert (await reserve(sessionmaker, redis_lua, sale_id)).reservation.id == saved
    assert (await state(sessionmaker, redis_lua, sale_id)).available == 10


async def test_overlapping_duplicates_create_one_reservation(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(units=100, per_customer_limit=50)
    await warm(sessionmaker, redis_lua, sale_id)
    outcomes = await asyncio.gather(
        *(attempt(sessionmaker, redis_lua, sale_id, "a", key="k") for _ in range(15))
    )
    assert set(outcomes) <= {"RESERVED", "REQUEST_IN_PROGRESS"}
    assert "RESERVED" in outcomes
    assert (await state(sessionmaker, redis_lua, sale_id)).held == 1


async def test_sold_out_comes_from_redis_and_not_from_the_lagging_status(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(units=1)
    await warm(sessionmaker, redis_lua, sale_id)
    async with sessionmaker() as session, session.begin():  # Postgres is behind
        await session.execute(
            update(Sale).where(Sale.id == sale_id).values(status=SaleStatus.SOLD_OUT)
        )
    assert await attempt(sessionmaker, redis_lua, sale_id, "a") == "RESERVED"
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id == sale_id).values(status=SaleStatus.LIVE))
    assert await attempt(sessionmaker, redis_lua, sale_id, "b", key="k") == "SOLD_OUT"
    assert await attempt(sessionmaker, redis_lua, sale_id, "b", key="k") == "SOLD_OUT"
    assert await keys(sessionmaker, sale_id) == ["COMPLETED", "COMPLETED"]


async def test_sold_out_does_not_hide_an_unfinished_success(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The buyer got the last unit, but the API died before it could say so."""
    sale_id = await make_sale(units=1)
    await warm(sessionmaker, redis_lua, sale_id)

    async def die(*_: Any) -> None:
        raise Killed

    monkeypatch.setattr(idempotency, "complete_lease", die)
    with pytest.raises(Killed):
        await reserve(sessionmaker, redis_lua, sale_id)
    monkeypatch.undo()
    await let_lease_run_out(sessionmaker, sale_id)
    assert (await reserve(sessionmaker, redis_lua, sale_id)).reservation.quantity == 1


async def test_a_buyer_before_the_start_leaves_no_trace_that_blocks_warming(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(status=SaleStatus.SCHEDULED, starts_in_s=30)
    assert await attempt(sessionmaker, redis_lua, sale_id, "a", key="k") == "SALE_NOT_LIVE"
    assert await keys(sessionmaker, sale_id) == []
    await warm(sessionmaker, redis_lua, sale_id)


async def test_stock_problems_answer_a_retryable_503_and_keep_old_answers(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    client_factory: ClientFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
) -> None:
    chosen = settings.model_copy(update={"inventory_strategy": "redis_lua"})
    sale_id = await make_sale()
    url = f"/v1/sales/{sale_id}/reservations"
    body = {"quantity": 1}
    known = {"X-Customer-Id": "a", "Idempotency-Key": "k"}
    unknown = {"X-Customer-Id": "b", "Idempotency-Key": "k"}
    await warm(sessionmaker, redis_lua, sale_id)
    async with client_factory(chosen) as client:
        first = await client.post(url, json=body, headers=known)
        assert first.status_code == 201
        await redis.flushdb()  # the keys of a live sale are gone
        for _ in range(2):
            refused = await client.post(url, json=body, headers=unknown)
            assert refused.status_code == 503
            assert (refused.json()["code"], refused.json()["retryable"]) == (
                "STOCK_UNAVAILABLE",
                True,
            )
            assert refused.headers["Retry-After"] == "1"
        assert (await client.post(url, json=body, headers=known)).json() == first.json()
    assert await redis.dbsize() == 0  # nobody refilled the sale
    down = chosen.model_copy(update={"redis_url": "redis://127.0.0.1:1/0"})
    async with client_factory(down) as client:
        assert (await client.post(url, json=body, headers=unknown)).status_code == 503
        assert (await client.post(url, json=body, headers=known)).json() == first.json()
    assert await keys(sessionmaker, sale_id) == ["COMPLETED"]
