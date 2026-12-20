"""Local-lock strategy: the naive code behind one `asyncio.Lock` per sale.

Correct while a single process handles every request (one replica, Uvicorn `--workers 1`). With
several replicas each has its own lock, so they race exactly like `naive`. The unsafe code is
reused as is, so the lock is the only difference between the two strategies.

The lock is taken in `guard()`, around the whole transaction. Releasing it inside `reserve()`,
before the commit, would let the next buyer read stock that does not include this purchase yet.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from weakref import WeakValueDictionary

from sqlalchemy.ext.asyncio import AsyncSession

from app.strategies.base import InventoryStrategy, ReserveCommand, ReserveResult
from app.strategies.naive import NaiveStrategy


class LocalLockStrategy(InventoryStrategy):
    name = "local_lock"

    def __init__(self, race_delay_ms: int = 0) -> None:
        self._unsafe = NaiveStrategy(race_delay_ms)
        # Weak values: a lock disappears when nobody holds or awaits it. The guard runs before the
        # sale is looked up, so requests for made-up sale IDs would otherwise fill memory.
        self._locks: WeakValueDictionary[uuid.UUID, asyncio.Lock] = WeakValueDictionary()

    @asynccontextmanager
    async def guard(self, sale_id: uuid.UUID) -> AsyncIterator[None]:
        lock = self._locks.setdefault(sale_id, asyncio.Lock())
        async with lock:
            yield

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        return await self._unsafe.reserve(session, command)
