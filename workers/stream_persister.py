"""Writes what `redis_lua` did in Redis to Postgres. Run with: python -m workers.stream_persister

Selling does not wait for it. Until it has caught up, the counters, the ledger and the sale's status
in Postgres show an earlier moment. Several may run: one works, the others stand by.

An event that cannot be applied stops it, loudly, and it keeps trying: leaving one out would make
every later number wrong. It runs with every strategy, so events are not left behind by a change.
"""

import structlog

from app.services import stream
from app.strategies.redis_stock import EventStream
from workers.common import WorkerContext, main

logger = structlog.stdlib.get_logger(__name__)


async def tick(context: WorkerContext) -> None:
    limit = context.settings.persister_batch_size
    events = EventStream(context.redis)
    total = 0
    while not context.stop.is_set():
        async with context.sessionmaker() as session:
            read = await stream.persist_next(session, events, limit)
        total += read
        if read < limit:
            break
    if total:
        logger.info("events_persisted", count=total)


if __name__ == "__main__":
    main("stream_persister", (tick, lambda settings: settings.persister_interval_ms))
