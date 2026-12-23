"""Moves sales through SCHEDULED -> WARMING -> LIVE -> ENDED. Run with:
python -m workers.sale_scheduler

After downtime the next tick catches up, because it compares each sale with the current time
instead of relying on timers. Safe to run several times.
"""

import structlog

from app.services import sales
from workers.common import WorkerContext, main

logger = structlog.stdlib.get_logger(__name__)


async def tick(context: WorkerContext) -> None:
    async with context.sessionmaker() as session:
        ended = await sales.end_due_sales(session)
        warmed = 0
        for sale_id in await sales.sales_to_warm(session):
            if context.stop.is_set():
                return
            try:
                warmed += await sales.warm_sale(session, context.strategy, sale_id)
            except Exception:
                # Stays SCHEDULED and is retried; the other sales still start.
                logger.exception("warm_failed", sale_id=str(sale_id))
        started = await sales.start_due_sales(session)
    if ended or warmed or started:
        logger.info("sales_moved", warming=warmed, live=started, ended=ended)


if __name__ == "__main__":
    main("sale_scheduler", (tick, lambda settings: settings.scheduler_interval_ms))
