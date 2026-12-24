"""Async Redis client (`redis.asyncio`). One client (and its connection pool) per process."""

from redis.asyncio import BlockingConnectionPool, Redis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff

# Buyers above this number wait for a connection instead of opening thousands of them.
MAX_CONNECTIONS = 50
# A Redis that does not answer must not hold requests for long. Everything we send may be repeated,
# so the client's own retry after a timeout is safe.
TIMEOUT_S = 2.0


class UnsafeRedisSettings(RuntimeError):
    """This Redis could lose stock, so it must not own any."""


def create_redis(redis_url: str) -> Redis:
    # Does not connect; the pool opens connections on first command.
    pool = BlockingConnectionPool.from_url(
        redis_url,
        max_connections=MAX_CONNECTIONS,
        timeout=TIMEOUT_S,
        socket_timeout=TIMEOUT_S,
        socket_connect_timeout=TIMEOUT_S,
        decode_responses=True,
        retry=Retry(ExponentialBackoff(cap=0.1, base=0.05), retries=1),
    )
    return Redis.from_pool(pool)


async def check_settings(redis: Redis, *, require_persistence: bool) -> None:
    """Raises if Redis may evict keys or, when it matters, forgets them on restart."""
    # A value may be set for a policy such as allkeys-lru even though it has no effect without
    # maxmemory; it is refused anyway, because the limit can be set later.
    settings = await redis.config_get("maxmemory-policy", "appendonly")
    problems = []
    if settings["maxmemory-policy"] != "noeviction":
        problems.append(f"maxmemory-policy is {settings['maxmemory-policy']}, must be noeviction")
    if require_persistence and settings["appendonly"] != "yes":
        problems.append("appendonly is off")
    if problems:
        raise UnsafeRedisSettings("; ".join(problems))
