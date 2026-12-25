"""A paused sale: what was under way is either finished before the pause or refused after it.

If one slipped through, its unit would not be counted by a rebuild and could be sold again."""

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime

import pytest
from redis.asyncio import Redis
from sqlalchemy import func, select

from app.core.errors import AppError
from app.db.models import IdempotencyKey, Order, Payment, Reservation, Sale
from app.services.checkout import start_checkout
from app.services.payments.webhooks import apply_event
from app.services.reconcile import pause, resume
from app.services.reservations import create_reservation, release_reservation
from app.strategies.redis_lua import RedisLuaStrategy
from app.strategies.redis_stock import HoldStatus, ReserveOutcome
from tests.concurrency.helpers import Sessions, hold, wait_until_blocked
from tests.conftest import SaleFactory
from tests.integration.test_redis_lua import state, warm
from tests.payments import FakeProvider, captured

ACTIONS = ["reserve", "checkout", "release", "payment"]


async def epoch_of(sessions: Sessions, sale_id: uuid.UUID) -> uuid.UUID:
    async with sessions() as session:
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == sale_id))
    assert epoch is not None
    return epoch


@dataclass
class Scene:
    sessions: Sessions
    strategy: RedisLuaStrategy
    sale_id: uuid.UUID
    epoch: uuid.UUID
    act: Callable[[], Awaitable[object]]

    async def outcome(self) -> str:
        try:
            await self.act()
        except AppError as exc:
            return exc.code
        return "done"

    async def pause(self) -> datetime | None:
        async with self.sessions() as session:
            return await pause(session, self.sale_id, self.epoch)

    async def saved(self) -> dict[str, int]:
        """What a rebuild would count."""
        async with self.sessions() as session:

            async def count(*where: object) -> int:
                statement = select(func.count()).where(*where)  # type: ignore[arg-type]
                return await session.scalar(statement) or 0

            keys = (IdempotencyKey.sale_id == self.sale_id, IdempotencyKey.response_code == 201)
            return {
                "reserve": await count(*keys, IdempotencyKey.key == "mine"),
                "checkout": await count(*keys, IdempotencyKey.key == "checkout"),
                "release": await count(
                    Reservation.sale_id == self.sale_id, Reservation.status == "RELEASED"
                ),
                "payment": await count(
                    Payment.order_id == Order.id,
                    Order.sale_id == self.sale_id,
                    Payment.status == "CAPTURED",
                ),
            }


@pytest.fixture
async def scene(
    request: pytest.FixtureRequest,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis_lua: RedisLuaStrategy,
) -> Scene:
    sale_id = await make_sale(units=5, per_customer_limit=5)
    await warm(sessionmaker, redis_lua, sale_id)
    provider = FakeProvider()
    held = await hold(sessionmaker, redis_lua, sale_id, "a")

    async def reserve() -> object:
        async with sessionmaker() as session:
            return await create_reservation(
                session,
                redis_lua,
                sale_id=sale_id,
                customer_id="a",
                quantity=1,
                idempotency_key="mine",
            )

    async def checkout() -> object:
        async with sessionmaker() as session:
            return await start_checkout(
                session,
                redis_lua,
                provider,
                reservation_id=held,
                customer_id="a",
                idempotency_key="checkout",
            )

    async def release() -> object:
        async with sessionmaker() as session:
            await release_reservation(session, redis_lua, reservation_id=held, customer_id="a")
        return None

    order = ""
    if request.param == "payment":
        async with sessionmaker() as session:
            started = await start_checkout(
                session,
                redis_lua,
                provider,
                reservation_id=held,
                customer_id="a",
                idempotency_key="before",
            )
        order = str(started.checkout.provider_order_id)

    async def payment() -> object:
        async with sessionmaker() as session:
            await apply_event(session, redis_lua, "mock", captured(order))
        return None

    actions = {"reserve": reserve, "checkout": checkout, "release": release, "payment": payment}
    return Scene(
        sessionmaker,
        redis_lua,
        sale_id,
        await epoch_of(sessionmaker, sale_id),
        actions[request.param],
    )


@pytest.mark.parametrize(
    ("scene", "name"), [(name, name) for name in ACTIONS], indirect=["scene"], ids=ACTIONS
)
async def test_the_pause_waits_for_whoever_has_already_looked(
    scene: Scene, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    looked, go_on = asyncio.Event(), asyncio.Event()
    real = scene.strategy.require_open
    calls = 0
    # Stop at the last look before the commit. Checkout and release copy the hold first.
    last = {"reserve": 1, "checkout": 3, "release": 3, "payment": 1}[name]

    async def look_then_wait(*args: object) -> None:
        nonlocal calls
        await real(*args)  # type: ignore[arg-type]
        calls += 1
        if calls == last:
            looked.set()
            await go_on.wait()

    monkeypatch.setattr(scene.strategy, "require_open", look_then_wait)
    action = asyncio.create_task(scene.outcome())
    async with asyncio.timeout(5):
        await looked.wait()
    pausing = asyncio.create_task(scene.pause())
    await wait_until_blocked(scene.sessions)
    assert not pausing.done()
    go_on.set()
    assert await action == "done"
    assert await pausing is not None
    assert (await scene.saved())[name] == 1  # so a rebuild that starts now counts it


@pytest.mark.parametrize(
    ("scene", "name"), [(name, name) for name in ACTIONS], indirect=["scene"], ids=ACTIONS
)
async def test_after_the_pause_nothing_is_saved_any_more(
    scene: Scene, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Redis has done its part for the reserve; only then comes the pause."""
    real = scene.strategy.require_open
    first = True

    async def pause_then_look(*args: object) -> None:
        nonlocal first
        if first:
            first = False
            assert await scene.pause() is not None
        await real(*args)  # type: ignore[arg-type]

    monkeypatch.setattr(scene.strategy, "require_open", pause_then_look)
    assert await scene.outcome() == "STOCK_UNAVAILABLE"
    assert (await scene.saved())[name] == 0
    held = (await state(scene.sessions, scene.strategy, scene.sale_id)).held
    assert held == (2 if name == "reserve" else 1)


@pytest.mark.parametrize("scene", ["checkout"], indirect=True)
async def test_a_checkout_that_spans_a_rebuild_is_not_saved(
    scene: Scene, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The rebuild happens during the provider call and carries the hold over, so everything looks
    normal afterwards, except that it is another stock."""
    real = FakeProvider.create_order

    async def new_stock(self: FakeProvider, *args: object) -> str:
        async with scene.sessions() as session, session.begin():
            sale = (
                await session.execute(select(Sale).where(Sale.id == scene.sale_id))
            ).scalar_one()
            sale.stock_epoch = uuid.uuid4()
            [hold_key] = await redis.keys("fg:reservation:*")
            await redis.hset(hold_key, "epoch", str(sale.stock_epoch))
        return await real(self, *args)  # type: ignore[arg-type]

    monkeypatch.setattr(FakeProvider, "create_order", new_stock)
    assert await scene.outcome() == "STOCK_UNAVAILABLE"
    assert (await scene.saved())["checkout"] == 0


@pytest.mark.parametrize("scene", ["reserve"], indirect=True)
async def test_only_the_latest_pause_can_be_ended(scene: Scene) -> None:
    first = await scene.pause()
    second = await scene.pause()  # another reconciler took over
    assert first is not None and second is not None
    async with scene.sessions() as session:
        assert await pause(session, scene.sale_id, uuid.uuid4()) is None
        assert not await resume(session, scene.sale_id, scene.epoch, first)
        assert not await resume(session, scene.sale_id, uuid.uuid4(), second)
        assert await scene.outcome() == "STOCK_UNAVAILABLE"
        assert await resume(session, scene.sale_id, scene.epoch, second)
    assert await scene.outcome() == "done"


async def test_scripts_do_not_mix_epochs(
    redis: Redis, sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    """A hold of an earlier epoch holds nothing in this one, whatever its hash still says."""
    old_sale, new_sale = await make_sale(units=5), await make_sale(units=5)
    for sale_id in (old_sale, new_sale):
        await warm(sessionmaker, redis_lua, sale_id)
    old, new = await epoch_of(sessionmaker, old_sale), await epoch_of(sessionmaker, new_sale)
    stock = redis_lua._stock
    reservation_id = uuid.uuid4()
    await stock.reserve(old, reservation_id, "a", 1)
    assert await stock.end_hold(new, reservation_id, HoldStatus.SOLD) == (False, None)
    again = await stock.reserve(new, reservation_id, "a", 1)
    assert again.outcome is ReserveOutcome.NEW  # and not KNOWN: it takes a unit of the new stock
    assert await stock.end_hold(old, reservation_id, HoldStatus.SOLD) == (False, None)
    assert await stock.end_hold(new, reservation_id, HoldStatus.SOLD) == (True, HoldStatus.SOLD)
