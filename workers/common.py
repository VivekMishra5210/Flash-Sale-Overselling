"""The run loop shared by all workers. Each worker is its own process and container.

A tick may fail (Postgres down, tables not migrated yet): it is logged and tried again, with
growing pauses. SIGTERM and SIGINT only set a flag: the transaction in progress finishes, then the
process exits with code 0.
"""

import asyncio
import signal
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass

import structlog
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.core.logging import configure_logging
from app.db.redis import create_redis
from app.db.session import create_engine, create_sessionmaker
from app.observability.metrics import (
    LOOP_FAILURES,
    LOOP_INTERVAL,
    LOOP_SECONDS,
    LOOP_SUCCESS,
    PoolUse,
    SystemState,
    serving,
    timed,
)
from app.services.payments.base import PaymentProvider
from app.services.payments.factory import create_provider
from app.strategies.base import InventoryStrategy
from app.strategies.factory import create_strategy

logger = structlog.stdlib.get_logger(__name__)

MAX_RETRY_PAUSE_S = 10.0


@dataclass(frozen=True, slots=True)
class WorkerContext:
    settings: Settings
    sessionmaker: async_sessionmaker[AsyncSession]
    strategy: InventoryStrategy
    stop: asyncio.Event  # ticks with several transactions check it between them
    redis: Redis
    engine: AsyncEngine
    payments: PaymentProvider | None = None  # only for a worker that asks for it
    system: SystemState | None = None  # only for the worker that reports it


Tick = Callable[[WorkerContext], Awaitable[None]]
# A tick and how to read its interval (ms) from the settings.
Job = tuple[Tick, Callable[[Settings], int]]


async def run_loop(context: WorkerContext, tick: Tick, interval_s: float) -> None:
    failures = 0
    name = tick.__name__
    LOOP_INTERVAL.labels(name).set(interval_s)
    LOOP_FAILURES.labels(name)  # exists from the start, with 0
    LOOP_SUCCESS.labels(name).set_to_current_time()  # so one that never succeeds is noticed too
    while not context.stop.is_set():
        try:
            with timed(LOOP_SECONDS.labels(name)):
                await tick(context)
            failures = 0
            LOOP_SUCCESS.labels(name).set_to_current_time()
        except Exception:
            failures += 1
            LOOP_FAILURES.labels(name).inc()
            logger.exception("tick_failed", consecutive_failures=failures)
        pause = interval_s if failures == 0 else min(interval_s * 2**failures, MAX_RETRY_PAUSE_S)
        try:
            async with asyncio.timeout(pause):
                await context.stop.wait()
        except TimeoutError:
            pass


async def run_jobs(context: WorkerContext, jobs: Sequence[Job]) -> None:
    """Each job has its own loop, so one that keeps failing does not delay the others."""
    async with asyncio.TaskGroup() as group:
        for tick, interval_ms in jobs:
            group.create_task(run_loop(context, tick, interval_ms(context.settings) / 1000))


async def _run(
    name: str,
    jobs: Sequence[Job],
    connections: int,
    asks_provider: bool,
    system: SystemState | None,
) -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_json)
    structlog.contextvars.bind_contextvars(worker=name)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)

    engine = create_engine(settings.database_url, pool_size=connections)
    redis = create_redis(settings.redis_url)
    strategy = create_strategy(settings, redis)
    payments = create_provider(settings) if asks_provider else None
    context = WorkerContext(
        settings,
        create_sessionmaker(engine, every_merchant=True),
        strategy,
        stop,
        redis,
        engine,
        payments,
        system,
    )
    collectors = [PoolUse(engine, connections), *([system] if system else [])]
    logger.info("startup", strategy=settings.inventory_strategy)
    try:
        await strategy.start()
        with serving(settings.metrics_port, *collectors):
            await run_jobs(context, jobs)
    finally:
        if payments is not None:
            await payments.aclose()
        await redis.aclose()
        await engine.dispose()
        logger.info("shutdown")


def main(
    name: str,
    *jobs: Job,
    connections: int = 1,
    asks_provider: bool = False,
    system: SystemState | None = None,
) -> None:
    """`connections`: transactions at the same time, over all jobs."""
    asyncio.run(_run(name, jobs, connections, asks_provider, system))
