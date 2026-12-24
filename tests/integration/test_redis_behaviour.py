"""What `redis_lua` relies on Redis to do, checked on a real one (like test_postgres_locking.py)."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from redis.asyncio import Redis
from redis.exceptions import OutOfMemoryError, ResponseError

from app.db.redis import UnsafeRedisSettings, check_settings


@asynccontextmanager
async def config(redis: Redis, name: str, value: str) -> AsyncIterator[None]:
    before = (await redis.config_get(name))[name]
    assert before is not None
    await redis.config_set(name, value)
    try:
        yield
    finally:
        await redis.config_set(name, before)


async def test_a_script_that_fails_keeps_what_it_already_wrote(redis: Redis) -> None:
    """No rollback: a script must do all its checks before its first write."""
    with pytest.raises(ResponseError):
        await redis.eval("redis.call('SET', KEYS[1], 'x'); redis.call('INCR', KEYS[1])", 1, "half")
    assert await redis.get("half") == "x"


async def test_a_script_may_write_after_reading_the_clock(redis: Redis) -> None:
    script = """
    local now = redis.call('TIME')
    redis.call('SET', KEYS[1], now[1] * 1000 + math.floor(now[2] / 1000))
    return redis.call('GET', KEYS[1])
    """
    seconds, _ = await redis.time()
    stored = await redis.eval(script, 1, "clock")
    assert stored.isdigit()  # milliseconds do not turn into 1.7e+12
    assert abs(int(stored) - seconds * 1000) < 5000


async def test_when_memory_is_full_only_scripts_with_allow_oom_may_write(redis: Redis) -> None:
    await redis.set("kept", "1")
    async with config(redis, "maxmemory", "1"):
        with pytest.raises(OutOfMemoryError):
            await redis.eval("#!lua\nreturn redis.call('SET', KEYS[1], '1')", 1, "refused")
        await redis.eval(
            "#!lua flags=allow-oom\nreturn redis.call('SET', KEYS[1], '1')", 1, "allowed"
        )
        assert await redis.mget("kept", "refused", "allowed") == ["1", None, "1"]


async def test_unacknowledged_entries_come_back_to_the_same_consumer_name(redis: Redis) -> None:
    await redis.xgroup_create("s", "g", id="0", mkstream=True)
    ids = [await redis.xadd("s", {"n": n}) for n in range(3)]

    async def read(start: str) -> list[str]:
        streams: Any = await redis.xreadgroup("g", "same-name", {"s": start}, count=10)
        return [entry_id for _, entries in streams for entry_id, _ in entries]

    assert await read(">") == ids
    assert await read(">") == []  # delivered once ...
    await redis.xack("s", "g", ids[0])
    assert await read("0") == ids[1:]  # ... but kept, in order, until acknowledged


async def test_unsafe_settings_are_refused(redis: Redis) -> None:
    await check_settings(redis, require_persistence=False)
    async with config(redis, "maxmemory-policy", "allkeys-lru"):
        with pytest.raises(UnsafeRedisSettings, match="noeviction"):
            await check_settings(redis, require_persistence=False)
    async with config(redis, "appendonly", "no"):
        with pytest.raises(UnsafeRedisSettings, match="appendonly"):
            await check_settings(redis, require_persistence=True)
