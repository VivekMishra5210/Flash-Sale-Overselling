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
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.core.logging import configure_logging
from app.db.redis import create_redis
from app.db.session import create_engine, create_sessionmaker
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


Tick = Callable[[WorkerContext], Awaitable[None]]
# A tick and how to read its interval (ms) from the settings.
Job = tuple[Tick, Callable[[Settings], int]]


async def run_loop(context: WorkerContext, tick: Tick, interval_s: float) -> None:
    failures = 0
    while not context.stop.is_set():
        try:
            await tick(context)
            failures = 0
        except Exception:
            failures += 1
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


async def _run(name: str, jobs: Sequence[Job]) -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_json)
    structlog.contextvars.bind_contextvars(worker=name)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)

    engine = create_engine(
        settings.database_url, pool_size=1
    )  # one transaction at a time, shared by the jobs
    redis = create_redis(settings.redis_url)
    strategy = create_strategy(settings, redis)
    context = WorkerContext(settings, create_sessionmaker(engine), strategy, stop, redis)
    logger.info("startup", strategy=settings.inventory_strategy)
    try:
        await strategy.start()
        await run_jobs(context, jobs)
    finally:
        await redis.aclose()
        await engine.dispose()
        logger.info("shutdown")


def main(name: str, *jobs: Job) -> None:
    asyncio.run(_run(name, jobs))
