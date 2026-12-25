"""Publishes outbox rows to the Redis stream `fg:outbox`. Run with: python -m workers.outbox_relay

An event may be published twice, never lost (services/outbox.py). Safe to run several times.
"""

import structlog

from app.services import outbox
from workers.common import WorkerContext, main

logger = structlog.stdlib.get_logger(__name__)


async def tick(context: WorkerContext) -> None:
    limit = context.settings.outbox_batch_size
    published = limit
    while published == limit and not context.stop.is_set():
        async with context.sessionmaker() as session:
            published = await outbox.publish_next(session, context.redis, limit)
        if published:
            logger.info("outbox_published", count=published)


if __name__ == "__main__":
    main("outbox_relay", (tick, lambda settings: settings.outbox_interval_ms))
