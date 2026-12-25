"""The transactional outbox: events are rows first, written with the change they announce, and are
published to a Redis stream afterwards by `outbox_relay`.

Published at least once, and in no promised order. Redis and Postgres share no transaction, so a
relay that dies between publishing and marking publishes again. Marking first would lose events
instead. Each copy has the same `event_id`; a consumer saves it together with its own effect and
skips ids it knows (ADR-0006).
"""

import json
import uuid
from enum import StrEnum
from typing import Any

import structlog
from redis.asyncio import Redis
from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import OutboxEvent

logger = structlog.stdlib.get_logger(__name__)

STREAM = "fg:outbox"
# Old entries go, read or not: the table has them all, and Redis must keep room for the stock.
STREAM_LENGTH = 10_000
MEMORY_SHARE = 0.8  # above this the events wait in Postgres; the rest belongs to reservations


class OutboxType(StrEnum):
    ORDER_CONFIRMED = "order.confirmed"
    REFUND_REQUIRED = "refund.required"


async def add_order_event(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    order_id: uuid.UUID,
    event_type: OutboxType,
    payload: dict[str, Any],
) -> None:
    """Inside the transaction that makes the change being announced."""
    await session.execute(
        insert(OutboxEvent).values(
            tenant_id=tenant_id,
            aggregate_type="order",
            aggregate_id=order_id,
            event_type=event_type,
            payload={"order_id": str(order_id), **payload},
        )
    )


async def publish_next(session: AsyncSession, redis: Redis, limit: int) -> int:
    """Publish up to `limit` events, then mark them, in one transaction. Several relays share the
    work: each skips what another is publishing."""
    async with session.begin():
        events = (
            await session.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.id)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        ).all()
        if not events:
            return 0
        if await _memory_is_short(redis):
            logger.error("outbox_waits_for_redis_memory", events=len(events))
            return 0
        async with redis.pipeline(transaction=False) as pipe:
            for event in events:
                pipe.xadd(
                    STREAM,
                    {
                        "event_id": str(event.id),
                        "event_type": event.event_type,
                        "tenant_id": str(event.tenant_id),
                        "aggregate_type": event.aggregate_type,
                        "aggregate_id": str(event.aggregate_id),
                        "created_at": event.created_at.isoformat(),
                        "payload": json.dumps(event.payload),
                    },
                    maxlen=STREAM_LENGTH,
                    approximate=True,
                )
            await pipe.execute()
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_([event.id for event in events]))
            .values(published_at=func.now())
            .execution_options(synchronize_session=False)
        )
    return len(events)


async def _memory_is_short(redis: Redis) -> bool:
    memory = await redis.info("memory")
    limit = int(memory["maxmemory"])
    return limit > 0 and int(memory["used_memory"]) > MEMORY_SHARE * limit
