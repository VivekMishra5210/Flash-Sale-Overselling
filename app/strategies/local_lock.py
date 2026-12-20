"""Local-lock strategy: the naive code behind one `asyncio.Lock` per sale.

Correct only while a single process does all the writing. That is already false with one API
replica: the expiry worker is another process, so a reserve can overwrite the units it returned.
With several replicas, reserves race each other exactly like `naive`. The unsafe code is inherited
as is, so the lock is the only difference between the two strategies.

The lock is taken in `guard()`, around the whole transaction. Releasing it inside `reserve()`,
before the commit, would let the next buyer read stock that does not include this purchase yet.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from weakref import WeakValueDictionary

from app.strategies.naive import NaiveStrategy


class LocalLockStrategy(NaiveStrategy):
    name = "local_lock"

    def __init__(self, race_delay_ms: int = 0) -> None:
        super().__init__(race_delay_ms)
        # Weak values: a lock disappears when nobody holds or awaits it. The guard runs before the
        # sale is looked up, so requests for made-up sale IDs would otherwise fill memory.
        self._locks: WeakValueDictionary[uuid.UUID, asyncio.Lock] = WeakValueDictionary()

    @asynccontextmanager
    async def guard(self, sale_id: uuid.UUID) -> AsyncIterator[None]:
        lock = self._locks.setdefault(sale_id, asyncio.Lock())
        async with lock:
            yield
