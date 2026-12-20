"""Returns the stock of expired holds. Run with: python -m workers.expiry_worker

Nothing depends on how soon it runs: an overdue hold is already treated as expired wherever it is
read. Until this worker gets to it, its units are just not for sale. Safe to run several times.
"""

import structlog

from workers.common import WorkerContext, main

logger = structlog.stdlib.get_logger(__name__)


async def tick(context: WorkerContext) -> None:
    async with context.sessionmaker() as session, session.begin():
        sale_ids = await context.strategy.sales_with_due_holds(session)

    limit = context.settings.expiry_batch_size
    while sale_ids and not context.stop.is_set():
        unfinished = []
        for sale_id in sale_ids:  # one batch per sale and round, so a big sale cannot starve others
            if context.stop.is_set():
                return
            try:
                # Transaction: hold status + counters + ledger + sale status, for one batch.
                async with context.sessionmaker() as session, session.begin():
                    expired = await context.strategy.expire_due(session, sale_id, limit)
            except Exception:
                # One sale with damaged data must not stop expiry for all the others.
                logger.exception("expiry_failed", sale_id=str(sale_id))
                continue
            if expired:
                logger.info("holds_expired", sale_id=str(sale_id), count=expired)
            if expired == limit:
                unfinished.append(sale_id)
        sale_ids = unfinished


if __name__ == "__main__":
    main("expiry_worker", tick, lambda settings: settings.expiry_interval_ms)
