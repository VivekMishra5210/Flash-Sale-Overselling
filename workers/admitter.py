"""Lets waiting buyers in, at the rate of their sale and only while there are units (ADR-0007).
Run with: python -m workers.admitter

It creates no tokens: it only notes who is admitted, and the API signs the token when that buyer
polls. So nothing is lost if it dies, and several of them admit no faster than one.
"""

import structlog

from app.services.waiting_room import WaitingRoom, open_queues
from app.strategies.base import StockUnavailable
from workers.common import WorkerContext, main

logger = structlog.stdlib.get_logger(__name__)


async def tick(context: WorkerContext) -> None:
    waiting_room = WaitingRoom(context.redis, None, context.settings.queue_max_waiting)
    async with context.sessionmaker() as session:
        for rules in await open_queues(session):
            if context.stop.is_set():
                return
            try:
                async with session.begin():
                    try:
                        units = await context.strategy.units_left(session, rules.sale_id)
                    except StockUnavailable:
                        units = None  # nobody is admitted until it is known
                admitted = await waiting_room.admit(rules, units)
            except Exception:
                # The other sales go on.
                logger.exception("admission_failed", sale_id=str(rules.sale_id))
                continue
            if admitted:
                logger.info("admitted", sale_id=str(rules.sale_id), buyers=admitted)


if __name__ == "__main__":
    main("admitter", (tick, lambda settings: settings.admit_interval_ms))
