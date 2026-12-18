import time
import uuid

from httpx import AsyncClient

from app.config import Settings
from app.core.errors import PROBLEM_JSON
from tests.conftest import ClientFactory

# Nothing listens on port 1, so connecting fails immediately ("connection refused").
DEAD_REDIS_URL = "redis://127.0.0.1:1/0"
DEAD_POSTGRES_URL = "postgresql+asyncpg://flashguard:flashguard@127.0.0.1:1/flashguard"


async def test_healthz_returns_200(client: AsyncClient) -> None:
    response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_readyz_returns_200_with_real_postgres_and_redis(client: AsyncClient) -> None:
    response = await client.get("/readyz")
    assert response.status_code == 200, response.text
    assert response.json() == {"status": "ready"}


async def test_readyz_returns_503_problem_when_redis_is_down(
    settings: Settings, client_factory: ClientFactory
) -> None:
    dead = settings.model_copy(update={"redis_url": DEAD_REDIS_URL})
    async with client_factory(dead) as client:
        started = time.perf_counter()
        response = await client.get("/readyz")
        elapsed = time.perf_counter() - started

    assert response.status_code == 503
    assert response.headers["content-type"] == PROBLEM_JSON
    body = response.json()
    assert body["code"] == "DEPENDENCY_UNAVAILABLE"
    assert body["status"] == 503
    assert body["failed"] == ["redis"]  # Postgres is up, so only Redis is named
    assert "redis" in body["detail"]
    # Bounded by the 1s per-check timeout (plus slack), never a hang.
    assert elapsed < 2.0


async def test_readyz_names_postgres_when_postgres_is_down(
    settings: Settings, client_factory: ClientFactory
) -> None:
    dead = settings.model_copy(update={"database_url": DEAD_POSTGRES_URL})
    async with client_factory(dead) as client:
        response = await client.get("/readyz")

    assert response.status_code == 503
    assert response.json()["failed"] == ["postgres"]


async def test_request_id_is_echoed_when_valid(client: AsyncClient) -> None:
    response = await client.get("/healthz", headers={"X-Request-ID": "client-req-42"})
    assert response.headers["x-request-id"] == "client-req-42"


async def test_request_id_is_generated_when_missing(client: AsyncClient) -> None:
    response = await client.get("/healthz")
    generated = response.headers["x-request-id"]
    assert uuid.UUID(generated).version == 4


async def test_invalid_request_id_is_replaced(client: AsyncClient) -> None:
    response = await client.get("/healthz", headers={"X-Request-ID": "bad id {with} spaces"})
    replaced = response.headers["x-request-id"]
    assert replaced != "bad id {with} spaces"
    assert uuid.UUID(replaced).version == 4


async def test_request_id_appears_in_problem_body(client: AsyncClient) -> None:
    response = await client.get("/does-not-exist", headers={"X-Request-ID": "trace-me"})
    assert response.status_code == 404
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["request_id"] == "trace-me"
