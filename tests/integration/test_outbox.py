"""The relay publishes at least once, and a consumer that follows the rules acts once."""

import asyncio
import uuid
from typing import Any

import pytest
from redis.asyncio import Redis
from sqlalchemy import func, insert, select, text, update

from app.db.models import OutboxEvent, Sale
from app.services import outbox
from app.services.outbox import STREAM, OutboxType, add_order_event, publish_next
from tests.concurrency.helpers import Sessions
from tests.conftest import SaleFactory

Events = list[dict[str, Any]]


@pytest.fixture(autouse=True)
async def empty_outbox(sessionmaker: Sessions) -> None:
    """Other tests leave events behind, and the relay takes whatever it finds."""
    async with sessionmaker() as session, session.begin():
        await session.execute(update(OutboxEvent).values(published_at=func.now()))


async def add(sessions: Sessions, make_sale: SaleFactory, count: int) -> list[int]:
    sale_id = await make_sale()
    async with sessions() as session, session.begin():
        tenant_id = await session.scalar(select(Sale.tenant_id).where(Sale.id == sale_id))
        assert tenant_id is not None
        for number in range(count):
            await add_order_event(
                session,
                tenant_id=tenant_id,
                order_id=uuid.uuid4(),
                event_type=OutboxType.ORDER_CONFIRMED,
                payload={"number": number},
            )
    async with sessions() as session:
        ids = await session.scalars(
            select(OutboxEvent.id)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.id)
        )
        return list(ids)


async def publish(sessions: Sessions, redis: Redis, limit: int = 100) -> int:
    async with sessions() as session:
        return await publish_next(session, redis, limit)


async def published(redis: Redis) -> list[int]:
    client: Any = redis
    return [int(fields["event_id"]) for _, fields in await client.xrange(STREAM)]


async def test_events_are_published_and_marked(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis
) -> None:
    ids = await add(sessionmaker, make_sale, 5)
    assert [await publish(sessionmaker, redis, 2) for _ in range(4)] == [2, 2, 1, 0]
    assert await published(redis) == ids
    client: Any = redis
    [(_, fields)] = await client.xrange(STREAM, count=1)
    assert fields["event_type"] == "order.confirmed"
    assert '"number": 0' in fields["payload"]


async def test_a_relay_that_dies_before_marking_publishes_again_and_the_consumer_acts_once(
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ids = await add(sessionmaker, make_sale, 3)

    def die(*_: object) -> None:
        raise SystemExit  # after Redis has the events, before Postgres commits

    with monkeypatch.context() as patch:
        patch.setattr(outbox, "update", die)
        with pytest.raises(SystemExit):
            await publish(sessionmaker, redis)
    assert await publish(sessionmaker, redis) == 3
    copies = await published(redis)
    assert copies == ids + ids

    # A consumer as ADR-0006 asks for: the id is saved in the transaction of the effect.
    async with sessionmaker() as session:
        await session.execute(text("CREATE TEMP TABLE seen (event_id bigint PRIMARY KEY)"))
        await session.execute(text("CREATE TEMP TABLE effects (event_id bigint)"))
        for event_id in copies:
            await session.execute(
                text(
                    "WITH new AS (INSERT INTO seen VALUES (:id) ON CONFLICT DO NOTHING "
                    "RETURNING event_id) INSERT INTO effects SELECT event_id FROM new"
                ),
                {"id": event_id},
            )
        effects = await session.scalars(text("SELECT event_id FROM effects ORDER BY 1"))
        assert list(effects) == ids


async def test_several_relays_publish_each_event_once(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis
) -> None:
    ids = await add(sessionmaker, make_sale, 200)

    async def relay() -> None:
        idle = 0
        while idle < 3:  # an empty round can mean that others have locked the rest
            idle = 0 if await publish(sessionmaker, redis, 7) else idle + 1

    await asyncio.gather(*(relay() for _ in range(4)))
    assert sorted(await published(redis)) == ids


async def test_an_event_that_commits_late_is_not_skipped(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis
) -> None:
    """Ids are given at insert. A transaction with a smaller id may commit after a larger one."""
    sale_id = await make_sale()
    async with sessionmaker() as slow, slow.begin():
        tenant_id = await slow.scalar(select(Sale.tenant_id).where(Sale.id == sale_id))
        early = await slow.scalar(
            insert(OutboxEvent)
            .values(
                tenant_id=tenant_id,
                aggregate_type="order",
                aggregate_id=uuid.uuid4(),
                event_type="order.confirmed",
                payload={},
            )
            .returning(OutboxEvent.id)
        )
        [late] = await add(sessionmaker, make_sale, 1)
        assert await publish(sessionmaker, redis) == 1
    assert await publish(sessionmaker, redis) == 1
    assert early is not None
    assert await published(redis) == [late, early]
    assert early < late


async def test_events_wait_in_postgres_while_redis_is_nearly_full(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    ids = await add(sessionmaker, make_sale, 1)
    real, memory = redis.info, {"maxmemory": 100, "used_memory": 81}

    async def info(section: str) -> dict[str, int]:
        return memory if section == "memory" else await real(section)

    monkeypatch.setattr(redis, "info", info)
    assert await publish(sessionmaker, redis) == 0
    memory["used_memory"] = 79
    assert await publish(sessionmaker, redis) == 1
    assert await published(redis) == ids


async def test_the_stream_has_a_bounded_length(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(outbox, "STREAM_LENGTH", 100)
    await add(sessionmaker, make_sale, 700)
    while await publish(sessionmaker, redis, 100):
        pass
    client: Any = redis
    assert 100 <= await client.xlen(STREAM) <= 300  # Redis drops whole nodes, so about 100
