"""Shared fixtures. Tests use REAL Postgres and Redis (never SQLite or fakes): locally the
Compose stack's published ports (`make up`), in CI the workflow's service containers. Both match
the defaults in app/config.py."""

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.main import create_app


@asynccontextmanager
async def _running_client(settings: Settings) -> AsyncIterator[AsyncClient]:
    app = create_app(settings)
    # httpx's ASGITransport does not send ASGI lifespan events, so run the lifespan here
    # (it creates and later closes the DB engine and Redis client).
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


ClientFactory = Callable[[Settings], AbstractAsyncContextManager[AsyncClient]]


@pytest.fixture
def settings() -> Settings:
    return Settings(environment="test")


@pytest.fixture
async def client(settings: Settings) -> AsyncIterator[AsyncClient]:
    async with _running_client(settings) as c:
        yield c


@pytest.fixture
def client_factory() -> ClientFactory:
    """For tests that need an app with different settings (e.g. a dead dependency)."""
    return _running_client
