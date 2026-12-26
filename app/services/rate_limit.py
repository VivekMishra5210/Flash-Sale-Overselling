"""How often a merchant's own programs may call the merchant API (ADR-0008).

Buyers are not counted: a merchant's successful sale must not use up the merchant's limit. The limit
protects us from too much traffic, so without Redis every call is let through. Refusing all of them
would be the bigger failure.
"""

import asyncio
import math
import time
import uuid
from pathlib import Path

import structlog
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.errors import AppError

logger = structlog.stdlib.get_logger(__name__)

_SCRIPT = (Path(__file__).parent.parent / "lua" / "rate_limit.lua").read_text()
# Less than Redis normally gets: a limit is not worth waiting for. But a busy API process can take
# 100 ms just to notice the answer, and must not switch its limit off because of that.
TIMEOUT_S = 0.5
# After a failure Redis is not asked for this long, so a dead one does not slow every call.
PAUSE_AFTER_FAILURE_S = 1.0


class RateLimiter:
    def __init__(self, redis: Redis) -> None:
        self._script = redis.register_script(_SCRIPT)
        self._paused_until = 0.0

    async def check(self, tenant_id: uuid.UUID, per_second: int) -> None:
        """Raises RATE_LIMITED if the merchant has no call left."""
        if time.monotonic() < self._paused_until:
            return
        try:
            async with asyncio.timeout(TIMEOUT_S):
                wait_ms = int(await self._script(keys=[f"fg:rate:{tenant_id}"], args=[per_second]))
        except (RedisError, OSError, TimeoutError) as exc:
            self._paused_until = time.monotonic() + PAUSE_AFTER_FAILURE_S
            logger.warning("rate_limit_not_checked", error=repr(exc))
            return
        if wait_ms:
            raise AppError(
                code="RATE_LIMITED",
                status=429,
                title="Too many requests",
                detail=f"Your limit is {per_second} request(s) per second.",
                headers={"Retry-After": str(math.ceil(wait_ms / 1000))},
            )
