"""The reconciler and the relay as real processes, and the admin endpoint."""

import asyncio
import signal
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from redis.asyncio import Redis
from sqlalchemy import select, update

from app.config import Settings
from app.db.models import OutboxEvent, Sale
from app.services import reconcile
from app.services.reconcile import Outcome, sales_to_reconcile
from app.strategies.atomic import AtomicStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from tests.concurrency.helpers import Sessions, attempt, report_for
from tests.conftest import ADMIN_TOKEN, ClientFactory, SaleFactory
from tests.integration.test_crashes import wait_for
from tests.integration.test_rebuild import reports, sale_row
from tests.integration.test_redis_lua import state, take, warm
from tests.integration.test_workers import worker_process
from tests.payments import FakeProvider
from workers import reconciler
from workers.common import WorkerContext

ADMIN = {"X-Admin-Token": ADMIN_TOKEN}


async def test_the_worker_opens_a_sale_again_that_redis_lost(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    tmp_path: Path,
) -> None:
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, redis_lua, sale_id)
    assert await attempt(sessionmaker, redis_lua, sale_id, "a") == "RESERVED"
    environment = {
        "INVENTORY_STRATEGY": "redis_lua",
        "RECONCILE_INTERVAL_MS": "50",
        "MOCK_PAYMENT_URL": "http://127.0.0.1:1",
    }
    log = tmp_path / "log"
    async with worker_process(settings, "workers.reconciler", log, **environment) as process:

        async def open_again() -> bool:
            buyer = uuid.uuid4().hex
            return await attempt(sessionmaker, redis_lua, sale_id, buyer) == "RESERVED"

        assert await open_again()
        await redis.flushdb()
        await wait_for(open_again)
        process.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(process.wait(), timeout=10) == 0
    found = await state(sessionmaker, redis_lua, sale_id)
    assert found.held >= 2
    assert ("STOCK_MISSING", "REPAIRED") in await reports(sessionmaker, sale_id)


async def test_the_relay_process_publishes_and_stops(
    settings: Settings, sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis
) -> None:
    sale_id = await make_sale()
    async with worker_process(settings, "workers.outbox_relay", OUTBOX_INTERVAL_MS="20") as process:
        async with sessionmaker() as session, session.begin():
            tenant_id = await session.scalar(select(Sale.tenant_id).where(Sale.id == sale_id))
            event = OutboxEvent(
                tenant_id=tenant_id,
                aggregate_type="order",
                aggregate_id=uuid.uuid4(),
                event_type="order.confirmed",
                payload={},
            )
            session.add(event)

        async def published() -> bool:
            async with sessionmaker() as session:
                at = select(OutboxEvent.published_at).where(OutboxEvent.id == event.id)
                return await session.scalar(at) is not None

        await wait_for(published)
        process.send_signal(signal.SIGTERM)
        assert await asyncio.wait_for(process.wait(), timeout=10) == 0
    client: Any = redis
    ids = [fields["event_id"] for _, fields in await client.xrange("fg:outbox")]
    assert ids.count(str(event.id)) == 1


async def test_a_broken_sale_does_not_stop_the_others(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broken, healthy = await make_sale(units=5), await make_sale(units=5)
    for sale_id in (broken, healthy):
        await warm(sessionmaker, redis_lua, sale_id)
    await redis.flushdb()
    real = reconcile.reconcile_sale

    async def fail_for_one(engine: Any, strategy: Any, payments: Any, sale_id: uuid.UUID) -> Any:
        if sale_id == broken:
            raise RuntimeError("damaged")
        return await real(engine, strategy, payments, sale_id)

    monkeypatch.setattr(reconciler, "reconcile_sale", fail_for_one)
    context = WorkerContext(
        settings,
        sessionmaker,
        redis_lua,
        asyncio.Event(),
        redis,
        sessionmaker.kw["bind"],
        FakeProvider(),
    )
    await reconciler.tick(context)
    assert (await state(sessionmaker, redis_lua, healthy)).available == 5
    assert await attempt(sessionmaker, redis_lua, broken, "a") == "STOCK_UNAVAILABLE"


async def test_which_sales_are_checked(
    sessionmaker: Sessions, make_sale: SaleFactory, redis_lua: RedisLuaStrategy
) -> None:
    in_postgres, in_redis, long_over = [await make_sale(units=5) for _ in range(3)]
    paused = await make_sale(units=5)
    for sale_id in (in_redis, paused, long_over):
        await warm(sessionmaker, redis_lua, sale_id)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale)
            .where(Sale.id == long_over)
            .values(
                starts_at=Sale.starts_at - timedelta(days=9),
                ends_at=Sale.ends_at - timedelta(days=9),
            )
        )
        await session.execute(
            update(Sale).where(Sale.id == paused).values(stock_paused_at=Sale.starts_at)
        )
    day = timedelta(hours=24)
    async with sessionmaker() as session, session.begin():
        ours = await sales_to_reconcile(session, redis_lua, day)
        theirs = await sales_to_reconcile(session, AtomicStrategy(), day)
    assert ours[0] == paused  # closed sales first
    assert {in_redis, paused} <= set(ours)
    assert not {in_postgres, long_over} & set(ours)
    assert in_postgres in theirs
    assert not {in_redis, paused, long_over} & set(theirs)


async def test_reconciling_on_request(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    client_factory: ClientFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
) -> None:
    sale_id = await make_sale(units=5)
    await warm(sessionmaker, redis_lua, sale_id)
    await redis.flushdb()
    chosen = settings.model_copy(update={"inventory_strategy": "redis_lua"})
    async with client_factory(chosen, FakeProvider()) as client:
        path = f"/admin/reconcile?sale_id={sale_id}"
        assert (await client.post(path)).status_code == 401
        for outcome in (Outcome.REPAIRED, Outcome.OK):
            body = (await client.post(path, headers=ADMIN)).json()
            assert body == [{"sale_id": str(sale_id), "outcome": outcome}]
        unknown = f"/admin/reconcile?sale_id={uuid.uuid4()}"
        assert (await client.post(unknown, headers=ADMIN)).status_code == 404
        everything = (await client.post("/admin/reconcile", headers=ADMIN)).json()
        assert str(sale_id) in {found["sale_id"] for found in everything}
        report = (await client.get(f"/admin/sales/{sale_id}/invariants", headers=ADMIN)).json()
        assert report["drift"] == {"paused": False, "repaired": 1, "reported": 0, "dismissed": 0}
        assert report["ok"]
        # A reset ends a pause, and keeps the reports.
        async with sessionmaker() as session, session.begin():
            await session.execute(
                update(Sale).where(Sale.id == sale_id).values(stock_paused_at=Sale.starts_at)
            )
        assert (await client.post(f"/admin/sales/{sale_id}/reset", headers=ADMIN)).is_success
    assert not (await sale_row(sessionmaker, sale_id)).paused
    assert len(await reports(sessionmaker, sale_id)) == 1
    assert (await report_for(sessionmaker, sale_id)).ok


async def test_the_backlog_shows_a_dead_persister(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    stream = redis_lua.stream
    assert await stream.backlog() == (0, timedelta(0))
    sale_id = await make_sale(units=5, per_customer_limit=5)
    await warm(sessionmaker, redis_lua, sale_id)
    await take(sessionmaker, redis_lua, sale_id)
    await asyncio.sleep(0.05)
    for _ in range(2):  # without a group, and read but not acknowledged
        length, lag = await stream.backlog()
        assert length == 1
        assert timedelta(milliseconds=50) <= lag < timedelta(seconds=5)
        entries = await stream.read(10)
    await stream.acknowledge([entry_id for entry_id, _ in entries])
    assert (await stream.backlog())[1] == timedelta(0)
    await take(sessionmaker, redis_lua, sale_id)
    assert (await stream.backlog())[1] > timedelta(0)
