"""`kill -9` for the API and the persister in the middle of a sale. Both are real processes.

Buyers do what a sensible client does: no answer means the same request again, with the same key."""

import asyncio
import os
import socket
import sys
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
import structlog
from redis.asyncio import Redis
from sqlalchemy import func, select, update

from app.config import Settings
from app.db.models import IdempotencyKey, IdempotencyStatus, InventoryLedger
from app.services.invariants import check_sale
from app.strategies.redis_lua import RedisLuaStrategy
from tests.concurrency.helpers import Sessions
from tests.conftest import SaleFactory
from tests.integration.test_redis_lua import state, warm
from tests.payments import WEBHOOK_SECRET

logger = structlog.stdlib.get_logger(__name__)
UNITS = 120
BUYERS = 300


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class Service:
    """A process that can be killed and started again."""

    def __init__(self, settings: Settings, log: Path, *command: str, **env: str) -> None:
        self._command = command
        self._log = log
        self._env = {
            **os.environ,
            "DATABASE_URL": settings.database_url,
            "REDIS_URL": settings.redis_url,
            "ENVIRONMENT": "test",
            "INVENTORY_STRATEGY": "redis_lua",
            **env,
        }
        self._process: asyncio.subprocess.Process | None = None

    async def start(self) -> None:
        with self._log.open("ab") as log:
            self._process = await asyncio.create_subprocess_exec(
                sys.executable, "-m", *self._command, env=self._env, stdout=log, stderr=log
            )

    async def kill(self) -> None:
        if self._process is not None and self._process.returncode is None:
            self._process.kill()
            await self._process.wait()


@asynccontextmanager
async def running(*services: Service) -> AsyncIterator[None]:
    try:
        for service in services:
            await service.start()
        yield
    finally:
        for service in services:
            await service.kill()


async def wait_for(ready: Callable[[], Awaitable[bool]], timeout_s: float = 30) -> None:
    async with asyncio.timeout(timeout_s):
        while not await ready():  # noqa: ASYNC110 (other processes do it)
            await asyncio.sleep(0.02)


async def test_invariants_recover_after_the_api_and_the_persister_are_killed(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    redis: Redis,
    redis_lua: RedisLuaStrategy,
    tmp_path: Path,
) -> None:
    sale_id = await make_sale(units=UNITS)
    await warm(sessionmaker, redis_lua, sale_id)
    port = free_port()
    api = Service(
        settings,
        tmp_path / "api.log",
        "uvicorn",
        "app.main:create_app",
        "--factory",
        "--port",
        str(port),
        MOCK_PAYMENT_URL="http://127.0.0.1:1",
        MOCK_WEBHOOK_SECRET=WEBHOOK_SECRET,
    )
    # Small batches and pauses, so there is always something in the stream when it is killed.
    persister = Service(
        settings,
        tmp_path / "persister.log",
        "workers.stream_persister",
        PERSISTER_BATCH_SIZE="3",
        PERSISTER_INTERVAL_MS="20",
    )
    lost_answers = 0
    answers: Counter[str] = Counter()

    async def buyer(client: httpx.AsyncClient, number: int) -> str | None:
        """Until there is a final answer. Returns the reservation id."""
        nonlocal lost_answers
        await asyncio.sleep(number * 0.01)
        headers = {"X-Customer-Id": f"c{number}", "Idempotency-Key": str(uuid.uuid4())}
        while True:
            try:
                response = await client.post(
                    f"/v1/sales/{sale_id}/reservations", json={"quantity": 1}, headers=headers
                )
            except httpx.HTTPError as exc:
                lost_answers += not isinstance(exc, httpx.ConnectError)
            else:
                if response.status_code == 201:
                    answers["201"] += 1
                    return str(response.json()["id"])
                code = response.json()["code"]
                if code == "SOLD_OUT":
                    answers[code] += 1
                    return None
                assert code in ("REQUEST_IN_PROGRESS", "STOCK_UNAVAILABLE"), code
            await asyncio.sleep(0.05)

    async def api_is_up() -> bool:
        try:
            return (await client.get("/readyz")).status_code == 200
        except httpx.HTTPError:
            return False

    async def sold_so_far() -> int:
        return UNITS - (await state(sessionmaker, redis_lua, sale_id)).available

    async def kill_when(service: Service, units: int) -> int:
        """`kill -9` once that many units are taken; return how many events were waiting."""

        async def reached() -> bool:
            return await sold_so_far() >= units

        await wait_for(reached)
        await service.kill()
        return (await state(sessionmaker, redis_lua, sale_id)).waiting_events

    async with (
        httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", timeout=10, trust_env=False
        ) as client,
        running(api, persister),
    ):
        await wait_for(api_is_up)
        buyers = asyncio.gather(*(buyer(client, n) for n in range(BUYERS)))
        waiting = []
        for units in (20, 50):
            waiting.append(await kill_when(persister, units))
            waiting.append(await kill_when(api, units + 15))
            # The dead API's requests keep their keys for 30 s; let that time pass.
            async with sessionmaker() as session, session.begin():
                await session.execute(
                    update(IdempotencyKey)
                    .where(
                        IdempotencyKey.sale_id == sale_id,
                        IdempotencyKey.status == IdempotencyStatus.IN_PROGRESS,
                    )
                    .values(locked_until=func.now())
                )
            await api.start()
            await wait_for(api_is_up)
            await persister.start()
        reservations = [found for found in await asyncio.wait_for(buyers, 60) if found]

        async def drained() -> bool:
            return (await state(sessionmaker, redis_lua, sale_id)).waiting_events == 0

        await wait_for(drained)

    async with sessionmaker() as session:
        report = await check_sale(session, sale_id, redis_lua)
        ledger = await session.scalar(
            select(func.count())
            .select_from(InventoryLedger)
            .where(InventoryLedger.sale_id == sale_id, InventoryLedger.event_type == "RESERVED")
        )
    assert report is not None
    logger.info(  # shown by `uv run pytest -s`
        "CRASHES",
        answers=dict(answers),
        requests_cut_off=lost_answers,
        events_waiting_at_each_kill=waiting,
        redis=report.redis,
        ledger_rows=ledger,
    )
    assert max(waiting) > 0
    assert lost_answers > 0
    # Every unit went to exactly one buyer who knows about it: none lost, none sold twice.
    assert len(reservations) == len(set(reservations)) == UNITS == ledger
    assert answers == Counter({"201": UNITS, "SOLD_OUT": BUYERS - UNITS})
    assert report.ok, report.checks
