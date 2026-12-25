"""Letting buyers in: the rate, the pause without stock, a lost queue, and the whole way to a
reservation. Redis's clock is real here, so the rate tests take a second or two."""

import asyncio
import signal
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import func, select, update

from app.config import Settings
from app.db.models import Reservation, Sale, SaleStatus
from app.services.waiting_room import (
    PAUSE_AFTER_LOSS,
    QueueRules,
    WaitingRoom,
    open_queues,
    queue_keys,
)
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import InventoryStrategy, StockUnavailable, UnitsLeft
from app.strategies.redis_lua import RedisLuaStrategy
from tests.concurrency.helpers import Sessions
from tests.conftest import ADMIN_TOKEN, ClientFactory, SaleFactory
from tests.integration.test_merchant_api import create_product, new_merchant, sale_body
from tests.integration.test_queue import join, order, poll
from tests.integration.test_redis_lua import warm
from tests.integration.test_reservations import assert_problem
from tests.integration.test_workers import worker_process
from workers import admitter, expiry_worker
from workers.common import WorkerContext

PLENTY = UnitsLeft(1_000_000, 0)


@pytest.fixture(params=["atomic", "redis_lua"])
def strategy(request: pytest.FixtureRequest, redis_lua: RedisLuaStrategy) -> InventoryStrategy:
    return redis_lua if request.param == "redis_lua" else AtomicStrategy()


@pytest.fixture
def context(
    settings: Settings, sessionmaker: Sessions, redis: Redis, strategy: InventoryStrategy
) -> WorkerContext:
    engine = sessionmaker.kw["bind"]
    return WorkerContext(settings, sessionmaker, strategy, asyncio.Event(), redis, engine)


@pytest.fixture
async def shop(
    redis: Redis,
    with_queue: Settings,
    client_factory: ClientFactory,
    strategy: InventoryStrategy,
) -> AsyncIterator[AsyncClient]:
    settings = with_queue.model_copy(update={"inventory_strategy": strategy.name})
    async with client_factory(settings) as client:
        yield client


async def fill(redis: Redis, sale_id: uuid.UUID, buyers: int) -> WaitingRoom:
    """An open queue with buyers b0000, b0001, ..."""
    room = WaitingRoom(redis, None, 1)
    await room.open(sale_id, datetime.now(UTC) + timedelta(hours=1))
    if buyers:
        await redis.zadd(queue_keys(sale_id)[1], {f"b{i:04}": i + 1 for i in range(buyers)})
    return room


async def rules_of(sessions: Sessions, sale_id: uuid.UUID) -> QueueRules:
    async with sessions() as session:
        return next(rules for rules in await open_queues(session) if rules.sale_id == sale_id)


async def clock(redis: Redis) -> float:
    """Redis's clock, which decides. That of the test may differ: on WSL the wall clock jumps."""
    seconds, microseconds = await redis.time()
    return float(seconds) + float(microseconds) / 1e6


async def admitted(redis: Redis, sale_id: uuid.UUID) -> list[str]:
    return sorted(str(name) for name in await redis.hkeys(queue_keys(sale_id)[2]))


# --- The rate ---


@pytest.mark.parametrize("admitters", [1, 3])
async def test_the_rate_is_kept_however_many_admitters_there_are(
    redis: Redis, sessionmaker: Sessions, make_sale: SaleFactory, admitters: int
) -> None:
    sale_id = await make_sale(admit_rate=100)
    room, rules = await fill(redis, sale_id, 1000), await rules_of(sessionmaker, sale_id)
    await room.admit(rules, PLENTY)  # what was due from before
    before = len(await admitted(redis, sale_id))
    first, began = await clock(redis), time.monotonic()

    async def run() -> None:
        while time.monotonic() - began < 2:
            await room.admit(rules, PLENTY)
            await asyncio.sleep(0.03)

    await asyncio.gather(*(run() for _ in range(admitters)))
    names = await admitted(redis, sale_id)
    assert 150 <= len(names) - before <= (await clock(redis) - first) * 100 + 2
    # First come, first served, and nobody twice or not at all.
    assert names + await order(redis, sale_id) == [f"b{i:04}" for i in range(1000)]


async def test_time_without_an_admitter_does_not_end_in_a_wave(
    redis: Redis, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=10, starts_in_s=-1000)
    room, rules = await fill(redis, sale_id, 500), await rules_of(sessionmaker, sale_id)
    assert await room.admit(rules, PLENTY) == 10  # one second's worth, not 10,000
    assert await room.admit(rules, PLENTY) <= 1


async def test_a_slow_rate_is_not_lost_between_rounds(
    redis: Redis, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    """One per second and a round every 0.1 s: each round is due a tenth of a buyer."""
    sale_id = await make_sale(admit_rate=1)
    room, rules = await fill(redis, sale_id, 10), await rules_of(sessionmaker, sale_id)
    assert await room.admit(rules, PLENTY) == 1
    total, first = 0, await clock(redis)
    for _ in range(25):
        await asyncio.sleep(0.1)
        total += await room.admit(rules, PLENTY)
    assert 2 <= total <= await clock(redis) - first + 1


async def test_nobody_is_admitted_outside_the_sale(
    redis: Redis, sessionmaker: Sessions, make_sale: SaleFactory, context: WorkerContext
) -> None:
    future = await make_sale(admit_rate=5, starts_in_s=60, status=SaleStatus.WARMING)
    over = await make_sale(admit_rate=5, starts_in_s=-60, ends_in_s=-1)
    for sale_id in (future, over):
        await fill(redis, sale_id, 3)
    await admitter.tick(context)
    assert await admitted(redis, future) == await admitted(redis, over) == []
    # Nor if the scheduler has opened a sale too early.
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id == future).values(status=SaleStatus.LIVE))
    await admitter.tick(context)
    assert await admitted(redis, future) == []


async def test_two_real_admitters_together_keep_the_rate(
    redis: Redis, settings: Settings, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1000, admit_rate=20)
    await fill(redis, sale_id, 500)
    module, often = "workers.admitter", {"ADMIT_INTERVAL_MS": "50"}
    async with (
        worker_process(settings, module, **often) as one,
        worker_process(settings, module, **often) as two,
    ):
        async with asyncio.timeout(20):
            while not await admitted(redis, sale_id):  # noqa: ASYNC110 (another process does it)
                await asyncio.sleep(0.02)
        first, before = await clock(redis), len(await admitted(redis, sale_id))
        await asyncio.sleep(2)
        names, took = await admitted(redis, sale_id), await clock(redis) - first
        for process in (one, two):
            process.send_signal(signal.SIGTERM)
        codes = await asyncio.wait_for(asyncio.gather(one.wait(), two.wait()), timeout=10)
    assert list(codes) == [0, 0]
    assert 30 <= len(names) - before <= took * 20 + 2
    assert names == [f"b{i:04}" for i in range(len(names))]


# --- The stock ---


async def test_never_more_people_per_round_than_units(
    redis: Redis, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=100)
    room, rules = await fill(redis, sale_id, 50), await rules_of(sessionmaker, sale_id)
    assert await room.admit(rules, UnitsLeft(3, 0)) == 3


@pytest.mark.parametrize(
    ("units", "state"),
    [
        (UnitsLeft(0, 2), "PAUSED"),
        (UnitsLeft(0, 0), "SOLD_OUT"),
        (None, "PAUSED"),  # unknown is never "sold out"
    ],
)
async def test_nobody_is_admitted_without_units(
    redis: Redis,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    units: UnitsLeft | None,
    state: str,
) -> None:
    sale_id = await make_sale(admit_rate=100)
    room, rules = await fill(redis, sale_id, 5), await rules_of(sessionmaker, sale_id)
    assert await room.admit(rules, units) == 0
    assert await redis.hget(queue_keys(sale_id)[0], "state") == state
    assert len(await order(redis, sale_id)) == 5
    assert await room.admit(rules, UnitsLeft(1, 0)) == 1  # not final
    assert await redis.hget(queue_keys(sale_id)[0], "state") == "OPEN"


async def reserve(shop: AsyncClient, sale_id: uuid.UUID, customer: str, token: str) -> int:
    answer = await shop.post(
        f"/v1/sales/{sale_id}/reservations",
        json={},
        headers={
            "X-Customer-Id": customer,
            "Idempotency-Key": customer,
            "X-Admission-Token": token,
        },
    )
    return answer.status_code


async def test_a_unit_that_comes_back_goes_to_the_next_in_line(
    shop: AsyncClient,
    redis: Redis,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    context: WorkerContext,
) -> None:
    """The whole way: queue, admission, reservation, sold out, expiry, the next buyer."""
    sale_id = await make_sale(units=1, admit_rate=50)
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id == sale_id).values(hold_ttl_seconds=1))
    await warm(sessionmaker, context.strategy, sale_id)
    await fill(redis, sale_id, 0)
    tickets = {name: (await join(shop, sale_id, name))["ticket_id"] for name in ("a", "b", "c")}

    await admitter.tick(context)
    first = await poll(shop, sale_id, "a", tickets["a"])
    assert first["status"] == "ADMITTED"
    until = datetime.fromisoformat(first["admission_expires_at"]) - datetime.now(UTC)
    assert timedelta(seconds=170) < until < timedelta(seconds=181)
    assert await reserve(shop, sale_id, "a", first["admission_token"]) == 201

    for _ in range(3):
        await admitter.tick(context)
    second = await poll(shop, sale_id, "b", tickets["b"])
    assert (second["status"], second["position"]) == ("WAITING", 1)
    assert "No units" in second["detail"] and second["poll_after_ms"] >= 5000

    await asyncio.sleep(1.1)
    await expiry_worker.tick(context)
    await admitter.tick(context)
    assert await admitted(redis, sale_id) == ["a", "b"]
    second = await poll(shop, sale_id, "b", tickets["b"])
    assert await reserve(shop, sale_id, "b", second["admission_token"]) == 201
    assert (await poll(shop, sale_id, "c", tickets["c"]))["position"] == 1


async def test_when_everything_is_paid_the_queue_is_told(
    shop: AsyncClient,
    redis: Redis,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    context: WorkerContext,
) -> None:
    sale_id = await make_sale(units=1, admit_rate=50)
    await warm(sessionmaker, context.strategy, sale_id)
    await fill(redis, sale_id, 0)
    tickets = {name: (await join(shop, sale_id, name))["ticket_id"] for name in ("a", "b")}
    await admitter.tick(context)
    token = (await poll(shop, sale_id, "a", tickets["a"]))["admission_token"]
    assert await reserve(shop, sale_id, "a", token) == 201
    async with sessionmaker() as session, session.begin():
        hold = await session.scalar(select(Reservation.id).where(Reservation.sale_id == sale_id))
        if hold is None:  # redis_lua: the persister has not been here
            hold = uuid.UUID(str((await redis.keys("fg:reservation:*"))[0]).rsplit(":", 1)[1])
        assert await context.strategy.commit_sale(session, hold)
    await admitter.tick(context)
    assert (await poll(shop, sale_id, "b", tickets["b"]))["status"] == "SOLD_OUT"
    late = await shop.post(f"/v1/sales/{sale_id}/queue", headers={"X-Customer-Id": "z"})
    assert_problem(late, 409, "SOLD_OUT")


async def test_units_left_is_unknown_while_the_stock_is_not_in_order(
    sessionmaker: Sessions, redis: Redis, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    sale_id = await make_sale(units=5)
    atomic = AtomicStrategy()

    async def left(strategy: InventoryStrategy) -> UnitsLeft | None:
        async with sessionmaker() as session:
            return await strategy.units_left(session, sale_id)

    assert await left(atomic) == UnitsLeft(5, 0)
    assert await left(redis_lua) is None  # Postgres has it
    await warm(sessionmaker, redis_lua, sale_id)
    assert await left(redis_lua) == UnitsLeft(5, 0)
    assert await left(atomic) is None  # Redis has it
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.id == sale_id).values(stock_paused_at=func.now())
        )
    assert await left(redis_lua) is None
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id == sale_id).values(stock_paused_at=None))
    await redis.flushdb()
    assert await left(redis_lua) is None


async def test_one_broken_sale_does_not_stop_the_others(
    redis: Redis,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    context: WorkerContext,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broken, unknown, healthy = [await make_sale(admit_rate=5) for _ in range(3)]
    for sale_id in (broken, unknown, healthy):
        await fill(redis, sale_id, 2)

    async def units_left(_: object, sale_id: uuid.UUID) -> UnitsLeft:
        if sale_id == broken:
            raise RuntimeError("damaged")
        if sale_id == unknown:
            raise StockUnavailable
        return PLENTY

    monkeypatch.setattr(context.strategy, "units_left", units_left)
    await admitter.tick(context)
    assert [len(await admitted(redis, s)) for s in (broken, unknown, healthy)] == [0, 0, 2]
    assert await redis.hget(queue_keys(unknown)[0], "state") == "PAUSED"


# --- A lost queue ---


async def test_after_a_loss_nobody_is_admitted_until_the_early_ones_are_back(
    shop: AsyncClient,
    redis: Redis,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    context: WorkerContext,
) -> None:
    sale_id = await make_sale(units=5, admit_rate=50)
    await warm(sessionmaker, context.strategy, sale_id)
    await fill(redis, sale_id, 0)
    ticket = (await join(shop, sale_id, "early"))["ticket_id"]
    rules = await rules_of(sessionmaker, sale_id)
    room = WaitingRoom(redis, None, 1)

    await redis.flushdb()
    await room.admit(rules, PLENTY)  # notices the loss
    await join(shop, sale_id, "new")
    assert await room.admit(rules, PLENTY) == 0
    queue = queue_keys(sale_id)[0]
    seconds, _ = await redis.time()
    wait = int(await redis.hget(queue, "resume_at") or 0) / 1000 - seconds
    assert wait == pytest.approx(PAUSE_AFTER_LOSS.total_seconds(), abs=2)
    assert (await poll(shop, sale_id, "early", ticket))["position"] == 1

    # The pause is over (moved, not waited for). One by one, the early one first.
    await redis.hset(queue, "resume_at", seconds * 1000 - 21)
    assert await room.admit(rules, UnitsLeft(1, 0)) == 1
    assert await admitted(redis, sale_id) == ["early"]


# --- Creating and resetting ---


async def test_a_merchant_creates_a_sale_with_a_waiting_room(
    shop: AsyncClient, redis: Redis, sessionmaker: Sessions
) -> None:
    merchant = await new_merchant(sessionmaker)
    body = sale_body(await create_product(shop, merchant), 3600)
    body |= {"waiting_room_enabled": True, "admit_rate_per_sec": 5}
    answer = await shop.post("/v1/sales", json=body, headers=merchant.headers)
    assert answer.status_code == 201, answer.text
    sale_id = uuid.UUID(answer.json()["id"])
    # It starts with an empty queue, not with a lost one.
    assert await redis.hget(queue_keys(sale_id)[0], "resume_at") == "0"
    assert (await join(shop, sale_id, "c"))["status"] == "WAITING"


async def test_a_reset_empties_the_queue(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory, context: WorkerContext
) -> None:
    sale_id = await make_sale(units=5, admit_rate=5)
    await join(shop, sale_id, "a")
    await redis.hset(queue_keys(sale_id)[2], "b", 1)
    answer = await shop.post(
        f"/admin/sales/{sale_id}/reset", headers={"X-Admin-Token": ADMIN_TOKEN}
    )
    assert answer.status_code == 204, answer.text
    assert await order(redis, sale_id) == await admitted(redis, sale_id) == []
    assert await redis.hget(queue_keys(sale_id)[0], "resume_at") == "0"
