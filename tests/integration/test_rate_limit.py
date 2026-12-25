"""The merchant API's rate limit: per merchant, exact, never for buyers, and open without Redis."""

import asyncio
import time
import uuid
from collections import Counter

import pytest
from httpx import AsyncClient, Response
from redis.asyncio import Redis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.core.security import hash_api_key
from app.db.models import Sale, Tenant
from app.services import rate_limit
from app.services.rate_limit import RateLimiter
from tests.conftest import ClientFactory, SaleFactory
from tests.integration.test_reservations import assert_problem

Sessions = async_sessionmaker[AsyncSession]
pytestmark = pytest.mark.usefixtures("redis")  # an empty one

DEAD_REDIS = "redis://localhost:1/0"


async def merchant_with_limit(sessions: Sessions, sale_id: uuid.UUID, limit: int) -> dict[str, str]:
    key = f"fg_{uuid.uuid4().hex}"
    async with sessions() as session, session.begin():
        await session.execute(
            update(Tenant)
            .where(Tenant.id == select(Sale.tenant_id).where(Sale.id == sale_id).scalar_subquery())
            .values(api_key_hash=hash_api_key(key), rate_limit_per_sec=limit)
        )
    return {"X-API-Key": key}


async def at_once(client: AsyncClient, url: str, headers: dict[str, str], n: int) -> list[Response]:
    return await asyncio.gather(*(client.get(url, headers=headers) for _ in range(n)))


async def test_the_limit_is_exact_and_per_merchant(
    client: AsyncClient,
    redis: Redis,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(rate_limit, "TIMEOUT_S", 30)  # however slow this machine is
    busy, quiet = await make_sale(), await make_sale()
    busy_key = await merchant_with_limit(sessionmaker, busy, 5)
    quiet_key = await merchant_with_limit(sessionmaker, quiet, 5)

    seconds, micros = await redis.time()  # the clock that decides
    answers = await at_once(client, f"/v1/sales/{busy}", busy_key, 40)
    seconds_after, micros_after = await redis.time()
    took = seconds_after - seconds + (micros_after - micros) / 1e6
    codes = Counter(answer.status_code for answer in answers)
    assert set(codes) == {200, 429}
    assert 5 <= codes[200] <= 5 + took * 5 + 1

    refused = next(answer for answer in answers if answer.status_code == 429)
    assert_problem(refused, 429, "RATE_LIMITED")
    assert refused.headers["Retry-After"] == "1"
    # The other merchant does not notice.
    assert (await client.get(f"/v1/sales/{quiet}", headers=quiet_key)).status_code == 200
    await asyncio.sleep(1)
    assert (await client.get(f"/v1/sales/{busy}", headers=busy_key)).status_code == 200


async def test_buyers_do_not_use_up_the_merchants_limit(
    client: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=30)
    key = await merchant_with_limit(sessionmaker, sale_id, 1)
    answers = await asyncio.gather(
        *(
            client.post(
                f"/v1/sales/{sale_id}/reservations",
                json={},
                headers={"X-Customer-Id": f"c{i}", "Idempotency-Key": f"k{i}"},
            )
            for i in range(30)
        )
    )
    assert {answer.status_code for answer in answers} == {201}
    assert (await client.get(f"/v1/sales/{sale_id}", headers=key)).status_code == 200


async def test_a_wrong_key_is_refused_before_the_limit(
    client: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    answers = await at_once(client, f"/v1/sales/{await make_sale()}", {"X-API-Key": "fg_no"}, 5)
    assert {answer.status_code for answer in answers} == {401}
    assert await redis.keys("fg:rate:*") == []


async def test_without_redis_every_call_is_let_through(
    settings: Settings,
    client_factory: ClientFactory,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
) -> None:
    sale_id = await make_sale()
    key = await merchant_with_limit(sessionmaker, sale_id, 1)
    async with client_factory(settings.model_copy(update={"redis_url": DEAD_REDIS})) as client:
        began = time.monotonic()
        for _ in range(10):
            assert (await client.get(f"/v1/sales/{sale_id}", headers=key)).status_code == 200
        assert time.monotonic() - began < 2.5  # not ten times the time limit


async def test_a_redis_that_does_not_answer_costs_little_time(
    redis: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    limiter = RateLimiter(redis)
    asked = 0

    async def hangs(**_: object) -> int:
        nonlocal asked
        asked += 1
        await asyncio.sleep(60)
        return 0

    monkeypatch.setattr(limiter, "_script", hangs)
    monkeypatch.setattr(rate_limit, "PAUSE_AFTER_FAILURE_S", 0.3)
    monkeypatch.setattr(rate_limit, "TIMEOUT_S", 0.1)
    began = time.monotonic()
    for _ in range(20):
        await limiter.check(uuid.uuid4(), 1)
    assert asked == 1
    assert time.monotonic() - began < 0.25
    await asyncio.sleep(0.35)
    await limiter.check(uuid.uuid4(), 1)
    assert asked == 2  # and then it is tried again


async def test_the_bucket_holds_one_second_and_forgets_itself(redis: Redis) -> None:
    limiter, tenant = RateLimiter(redis), uuid.uuid4()
    await limiter.check(tenant, 1000)
    assert 0 < await redis.pttl(f"fg:rate:{tenant}") <= 2000
    # A bucket from long ago is full, not fuller.
    await redis.hset(f"fg:rate:{tenant}", mapping={"tokens": 3, "at": 1})
    await limiter.check(tenant, 3)
    tokens = await redis.hget(f"fg:rate:{tenant}", "tokens")
    assert tokens is not None and float(tokens) == 2
