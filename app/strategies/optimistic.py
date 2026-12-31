"""Optimistic strategy: read without locking, write only if nobody else wrote in between.

Every write increments `version`, and the UPDATE requires the version that was read. A buyer who
loses reads again and retries, with a random pause so the losers do not all collide again.

Two details are easy to get wrong:
- `version` is read BEFORE the customer's units. In the other order, the same customer's other
  request could commit between the two reads and go unnoticed.
- Each UPDATE runs in a savepoint. An UPDATE that waited for another buyer and then matched 0 rows
  still holds the row lock. Rolling back to the savepoint releases it; without that, everyone would
  be blocked while this buyer sleeps.
"""

import asyncio
import random
from collections.abc import Awaitable, Callable

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Inventory
from app.observability.metrics import RETRIES, VERSION_CONFLICTS
from app.strategies.base import (
    Conflict,
    ContentionStats,
    CustomerLimitReached,
    ReserveCommand,
    Reserved,
    ReserveResult,
    SoldOut,
)
from app.strategies.postgres import PostgresStrategy
from app.strategies.queries import customer_units, record_hold

MAX_BACKOFF_MS = 100


def backoff_s(lost_attempts: int, base_ms: int) -> float:
    """Random pause of 0 to base x 2^(n-1) ms after the n-th lost attempt, capped."""
    ceiling_ms = min(MAX_BACKOFF_MS, base_ms * 2 ** (lost_attempts - 1))
    return random.uniform(0, ceiling_ms) / 1000


class OptimisticStrategy(PostgresStrategy):
    name = "optimistic"

    def __init__(
        self,
        max_attempts: int,
        backoff_ms: int,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._max_attempts = max_attempts
        self._backoff_ms = backoff_ms
        self._sleep = sleep  # tests replace it to stop a buyer in the middle of its pause
        self._stats = ContentionStats()

    @property
    def contention(self) -> ContentionStats:
        return self._stats

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        for attempt in range(1, self._max_attempts + 1):
            # READ COMMITTED: each statement has its own snapshot, so a retry sees new data.
            row = (
                await session.execute(
                    select(Inventory.available, Inventory.held, Inventory.version).where(
                        Inventory.sale_id == command.sale_id
                    )
                )
            ).one()
            if row.available < command.quantity:
                return SoldOut()
            taken = await customer_units(session, command)
            if taken + command.quantity > command.per_customer_limit:
                return CustomerLimitReached()

            savepoint = await session.begin_nested()
            won = await session.scalar(
                update(Inventory)
                .where(Inventory.sale_id == command.sale_id, Inventory.version == row.version)
                .values(
                    available=row.available - command.quantity,
                    held=row.held + command.quantity,
                    version=row.version + 1,
                )
                .returning(Inventory.sale_id)
            )
            if won is not None:
                await savepoint.commit()
                await record_hold(session, command, row.available - command.quantity)
                return Reserved()

            await savepoint.rollback()  # releases the row lock; must come before the pause
            self._stats.conflicts += 1
            VERSION_CONFLICTS.inc()
            if attempt < self._max_attempts:
                await self._sleep(backoff_s(attempt, self._backoff_ms))
                self._stats.retries += 1
                RETRIES.inc()
        return Conflict()
