"""The run loop shared by all workers. Each worker is its own process and container.

A tick may fail (Postgres down, tables not migrated yet): it is logged and tried again, with
growing pauses. SIGTERM and SIGINT only set a flag: the transaction in progress finishes, then the
process exits with code 0.
"""

import asyncio
import signal
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import structlog
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, get_settings
from app.core.logging import configure_logging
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


Tick = Callable[[WorkerContext], Awaitable[None]]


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


async def _run(name: str, tick: Tick, interval_ms: Callable[[Settings], int]) -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_json)
    structlog.contextvars.bind_contextvars(worker=name)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)

    engine = create_engine(settings.database_url, pool_size=1)  # one transaction at a time
    context = WorkerContext(settings, create_sessionmaker(engine), create_strategy(settings), stop)
    logger.info("startup", strategy=settings.inventory_strategy)
    try:
        await run_loop(context, tick, interval_ms(settings) / 1000)
    finally:
        await engine.dispose()
        logger.info("shutdown")


def main(name: str, tick: Tick, interval_ms: Callable[[Settings], int]) -> None:
    asyncio.run(_run(name, tick, interval_ms))
