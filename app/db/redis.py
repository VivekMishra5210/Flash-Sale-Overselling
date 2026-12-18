"""Async Redis client (`redis.asyncio`). One client (and its connection pool) per process."""

from redis.asyncio import Redis


def create_redis(redis_url: str) -> Redis:
    # Does not connect; the pool opens connections on first command.
    return Redis.from_url(redis_url, decode_responses=True)
