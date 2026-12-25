"""Reserving with an admission token. The answer that exists already comes first; a token that is
missing or forged costs nothing; one that has expired can never begin anything."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from httpx import AsyncClient, Response
from redis.asyncio import Redis
from sqlalchemy import func, select, update

from app.config import Settings
from app.core.admission import AdmissionKeys
from app.core.errors import AppError
from app.db.models import IdempotencyKey, Inventory, Reservation, Sale, SaleStatus
from app.services.reservations import create_reservation
from app.strategies.atomic import AtomicStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from app.strategies.redis_stock import RedisStock
from tests.concurrency.helpers import Sessions, wait_until_blocked
from tests.conftest import ClientFactory, SaleFactory
from tests.integration.test_queue import StatementCounter
from tests.integration.test_redis_lua import warm
from tests.integration.test_redis_reserve import Killed, let_lease_run_out
from tests.integration.test_reservations import assert_problem

NOW = datetime.now(UTC)
VALID, OVER = NOW + timedelta(hours=1), NOW - timedelta(seconds=1)


class Shop:
    def __init__(self, client: AsyncClient, keys: AdmissionKeys, sale_id: uuid.UUID) -> None:
        self.client, self.keys, self.sale_id = client, keys, sale_id

    async def reserve(
        self, until: datetime | None = VALID, *, key: str = "k", token: str | None = None
    ) -> Response:
        if until is not None and token is None:
            token = self.keys.token(self.sale_id, "c", until)
        headers = {"X-Customer-Id": "c", "Idempotency-Key": key}
        if token is not None:
            headers["X-Admission-Token"] = token
        return await self.client.post(
            f"/v1/sales/{self.sale_id}/reservations", json={}, headers=headers
        )


@pytest.fixture(params=["atomic", "redis_lua"])
def strategy_name(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
async def shop(
    strategy_name: str,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    with_queue: Settings,
    client_factory: ClientFactory,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
) -> AsyncIterator[Shop]:
    sale_id = await make_sale(units=10, per_customer_limit=10, admit_rate=1)
    if strategy_name == "redis_lua":
        await warm(sessionmaker, redis_lua, sale_id)
    settings = with_queue.model_copy(update={"inventory_strategy": strategy_name})
    async with client_factory(settings) as client:
        yield Shop(client, AdmissionKeys(settings.admission_secret.get_secret_value()), sale_id)


async def taken(sessions: Sessions, shop: Shop, redis: Redis) -> tuple[int, int]:
    """(units taken, idempotency keys)"""
    async with sessions() as session:
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == shop.sale_id))
        available = await session.scalar(
            select(Inventory.available).where(Inventory.sale_id == shop.sale_id)
        )
        keys = await session.scalar(
            select(func.count()).where(IdempotencyKey.sale_id == shop.sale_id)
        )
    if epoch is not None:
        counters = await RedisStock(redis, 60).counters(epoch)
        assert counters is not None
        available = counters.available
    return 10 - (available or 0), keys or 0


async def test_a_missing_or_forged_token_is_refused_without_postgres(
    shop: Shop, sessionmaker: Sessions, redis: Redis
) -> None:
    assert (await shop.reserve()).status_code == 201  # the process has seen this sale now
    good = shop.keys.token(shop.sale_id, "c", VALID)
    with StatementCounter() as statements:
        for token in (
            None,
            "nonsense",
            good[:-3],
            AdmissionKeys("another-secret-of-the-same-length-").token(shop.sale_id, "c", VALID),
            shop.keys.token(shop.sale_id, "somebody else", VALID),
            shop.keys.token(uuid.uuid4(), "c", VALID),
        ):
            for key in ("k", "new"):  # not even an existing answer is looked up
                answer = await shop.reserve(None, key=key, token=token)
                assert_problem(answer, 403, "ADMISSION_REQUIRED")
    assert statements.count == 0
    assert await taken(sessionmaker, shop, redis) == (1, 1)


async def test_an_expired_token_replays_but_never_begins(
    shop: Shop, sessionmaker: Sessions, redis: Redis
) -> None:
    refused = await shop.reserve(OVER)
    assert_problem(refused, 403, "ADMISSION_REQUIRED")
    assert await taken(sessionmaker, shop, redis) == (0, 0)  # and no trace of the key

    first = await shop.reserve(VALID)  # the same key, now admitted
    assert first.status_code == 201
    again = await shop.reserve(OVER)
    assert (again.status_code, again.json()) == (201, first.json())
    assert again.headers["Idempotency-Replayed"] == "true"

    assert_problem(await shop.reserve(OVER, key="another"), 403, "ADMISSION_REQUIRED")
    assert await taken(sessionmaker, shop, redis) == (1, 1)


async def test_an_expired_token_also_replays_a_no(shop: Shop, sessionmaker: Sessions) -> None:
    for i in range(10):
        assert (await shop.reserve(key=f"k{i}")).status_code == 201
    assert_problem(await shop.reserve(key="late"), 409, "SOLD_OUT")
    assert_problem(await shop.reserve(OVER, key="late"), 409, "SOLD_OUT")
    assert_problem(await shop.reserve(OVER, key="new"), 403, "ADMISSION_REQUIRED")


async def test_after_the_sale_the_answer_is_still_replayed(
    shop: Shop, sessionmaker: Sessions
) -> None:
    first = await shop.reserve()
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.id == shop.sale_id).values(status=SaleStatus.ENDED)
        )
    assert (await shop.reserve(OVER)).json() == first.json()
    assert (await shop.reserve(OVER, key="new")).status_code in (403, 409)


@pytest.mark.parametrize("strategy_name", ["atomic"], indirect=True)
async def test_a_retry_waits_for_a_first_request_that_has_not_committed(
    shop: Shop, sessionmaker: Sessions, redis: Redis
) -> None:
    """Looking for the key first and then refusing would tell this buyer "403" although their
    reservation is about to exist."""
    async with sessionmaker() as blocker, blocker.begin():
        await blocker.execute(
            select(Inventory).where(Inventory.sale_id == shop.sale_id).with_for_update()
        )
        first = asyncio.create_task(shop.reserve(VALID))
        await wait_until_blocked(sessionmaker, 1)
        retry = asyncio.create_task(shop.reserve(OVER))
        await wait_until_blocked(sessionmaker, 2)
    answers = await asyncio.gather(first, retry)
    assert [answer.status_code for answer in answers] == [201, 201]
    assert answers[0].json() == answers[1].json()
    assert await taken(sessionmaker, shop, redis) == (1, 1)


@pytest.mark.parametrize("strategy_name", ["redis_lua"], indirect=True)
@pytest.mark.parametrize("reached_redis", [True, False])
async def test_a_crashed_first_request_is_finished_only_if_redis_knows_it(
    shop: Shop,
    sessionmaker: Sessions,
    redis: Redis,
    monkeypatch: pytest.MonkeyPatch,
    reached_redis: bool,
) -> None:
    real = RedisLuaStrategy.reserve

    async def dies(self: RedisLuaStrategy, session: Any, command: Any) -> Any:
        if reached_redis:
            await real(self, session, command)
        raise Killed

    monkeypatch.setattr(RedisLuaStrategy, "reserve", dies)
    with pytest.raises(Killed):
        await shop.reserve(VALID)
    monkeypatch.undo()
    assert await taken(sessionmaker, shop, redis) == (int(reached_redis), 1)

    assert_problem(await shop.reserve(OVER), 409, "REQUEST_IN_PROGRESS")
    await let_lease_run_out(sessionmaker, shop.sale_id)
    retry = await shop.reserve(OVER)
    if reached_redis:
        assert retry.status_code == 201
    else:
        assert_problem(retry, 403, "ADMISSION_REQUIRED")
        assert await taken(sessionmaker, shop, redis) == (0, 1)
        # Admitted once more, the same key works at once.
        assert (await shop.reserve(VALID)).status_code == 201
    assert await taken(sessionmaker, shop, redis) == (1, 1)


async def test_the_service_refuses_if_nobody_checked_the_token(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1)
    async with sessionmaker() as session:
        with pytest.raises(AppError) as error:
            await create_reservation(
                session, AtomicStrategy(), sale_id=sale_id, customer_id="c", quantity=1,
                idempotency_key="k",
            )  # fmt: skip
        assert error.value.code == "ADMISSION_REQUIRED"
        found = select(func.count()).where(Reservation.sale_id == sale_id)
        assert await session.scalar(found) == 0


async def test_a_server_without_waiting_rooms_reserves_nothing(
    client: AsyncClient, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1)
    answer = await client.post(
        f"/v1/sales/{sale_id}/reservations",
        json={},
        headers={"X-Customer-Id": "c", "Idempotency-Key": "k", "X-Admission-Token": "x"},
    )
    assert_problem(answer, 503, "WAITING_ROOM_UNAVAILABLE")


async def test_a_sale_without_a_waiting_room_needs_no_token(
    client: AsyncClient, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    headers = {"X-Customer-Id": "c", "Idempotency-Key": "k"}
    url = f"/v1/sales/{sale_id}/reservations"
    assert (await client.post(url, json={}, headers=headers)).status_code == 201
