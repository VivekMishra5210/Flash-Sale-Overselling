"""Looks for differences between Redis, Postgres and the payment provider, and repairs what may be
repaired (ADR-0006). Run with: python -m workers.reconciler

Two loops, so that a slow provider does not delay the stock, and a third that only reports. Safe to
run several times: one works on a sale at a time, and an order is asked about by one.
"""

from datetime import timedelta

import structlog

from app.observability.metrics import SystemState
from app.services.overview import read_overview
from app.services.payments.polling import AT_ONCE, ask_about_unpaid_orders
from app.services.reconcile import Outcome, reconcile_sale, sales_to_reconcile
from app.strategies.redis_lua import RedisLuaStrategy
from workers.common import WorkerContext, main

logger = structlog.stdlib.get_logger(__name__)

# The persister looks for events ten times a second. This far behind, it is dead or stuck, and the
# stream is filling Redis.
LONGEST_LAG = timedelta(seconds=10)


async def tick(context: WorkerContext) -> None:
    assert context.payments is not None
    if isinstance(context.strategy, RedisLuaStrategy):
        length, lag = await context.strategy.stream.backlog()
        if lag > LONGEST_LAG:
            logger.error("stream_persister_is_behind", lag_s=lag.total_seconds(), entries=length)
    retention = timedelta(hours=context.settings.idempotency_retention_hours)
    async with context.sessionmaker() as session, session.begin():
        sale_ids = await sales_to_reconcile(session, context.strategy, retention)
    for sale_id in sale_ids:
        if context.stop.is_set():
            return
        try:
            outcome = await reconcile_sale(
                context.engine, context.strategy, context.payments, sale_id
            )
        except Exception:
            # One sale with damaged data must not stop the others. If it is paused, it stays so.
            logger.exception("reconcile_failed", sale_id=str(sale_id))
            continue
        if outcome is not Outcome.OK:
            logger.info("sale_reconciled", sale_id=str(sale_id), outcome=outcome)


async def ask_provider(context: WorkerContext) -> None:
    assert context.payments is not None
    asked = AT_ONCE
    while asked == AT_ONCE and not context.stop.is_set():
        async with context.sessionmaker() as session:
            asked = await ask_about_unpaid_orders(
                session,
                context.strategy,
                context.payments,
                check_after=timedelta(seconds=context.settings.payment_check_after_s),
            )
        if asked:
            logger.info("provider_asked", orders=asked)


async def measure(context: WorkerContext) -> None:
    """For the dashboard: the state of the whole system. A loop of its own, so that it neither waits
    for a rebuild nor delays one."""
    assert context.system is not None
    async with context.sessionmaker() as session:
        context.system.latest = await read_overview(session, context.redis)


if __name__ == "__main__":
    main(
        "reconciler",
        (tick, lambda settings: settings.reconcile_interval_ms),
        (ask_provider, lambda settings: settings.payment_check_interval_ms),
        (measure, lambda settings: settings.metrics_interval_ms),
        connections=3,
        asks_provider=True,
        system=SystemState(),
    )
