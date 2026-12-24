"""Returns the stock of expired holds, closes orders that were not paid in time, and deletes old
idempotency keys.
Run with: python -m workers.expiry_worker

Nothing depends on how soon it runs: an overdue hold is already treated as expired wherever it is
read. Until this worker gets to it, its units are just not for sale, and its unpaid order still says
PENDING_PAYMENT. A key deleted late is only remembered longer. Safe to run several times.
"""

from datetime import timedelta

import structlog

from app.services import idempotency, orders
from workers.common import WorkerContext, main

logger = structlog.stdlib.get_logger(__name__)

KEYS_PER_TRANSACTION = 500
ORDERS_PER_TRANSACTION = 500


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


async def fail_unpaid_orders(context: WorkerContext) -> None:
    failed = ORDERS_PER_TRANSACTION
    while failed == ORDERS_PER_TRANSACTION and not context.stop.is_set():
        async with context.sessionmaker() as session, session.begin():
            failed = await orders.fail_unpaid_orders(
                session, context.strategy, ORDERS_PER_TRANSACTION
            )
        if failed:
            logger.info("unpaid_orders_failed", count=failed)


async def delete_old_keys(context: WorkerContext) -> None:
    retention = timedelta(hours=context.settings.idempotency_retention_hours)
    deleted = KEYS_PER_TRANSACTION
    while deleted == KEYS_PER_TRANSACTION and not context.stop.is_set():
        # Transaction: one small batch, so its row locks are short and SIGTERM is quick.
        async with context.sessionmaker() as session, session.begin():
            deleted = await idempotency.delete_old_keys(session, retention, KEYS_PER_TRANSACTION)
        if deleted:
            logger.info("idempotency_keys_deleted", count=deleted)


if __name__ == "__main__":
    main(
        "expiry_worker",
        (tick, lambda settings: settings.expiry_interval_ms),
        (fail_unpaid_orders, lambda settings: settings.expiry_interval_ms),
        (delete_old_keys, lambda settings: settings.idempotency_cleanup_interval_ms),
    )
