"""Shared fixtures. Tests use REAL Postgres and Redis (never SQLite or fakes): locally the
Compose stack's published ports (`make up`), in CI the workflow's service containers. Both match
the defaults in app/config.py.

Tests use their own database on that Postgres (`<name>_test`), created and migrated here, so they
never touch seeded or benchmark data."""

import asyncio
import os
import secrets
import uuid
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Protocol

import pytest
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from pydantic import SecretStr
from redis.asyncio import Redis
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import Settings
from app.db.models import Product, Sale, SaleStatus, Tenant
from app.db.redis import create_redis
from app.db.session import create_engine, create_sessionmaker
from app.main import create_app
from app.services.ledger import create_inventory
from app.services.payments.base import PaymentProvider
from app.strategies.redis_lua import RedisLuaStrategy

ADMIN_TOKEN = "test-admin-token"


# Lets several parts of the suite run at the same time, each with its own databases:
# TEST_PART=2 uses `<name>_test_2` and Redis database 3. Unset: `<name>_test` and 1. At most 14.
TEST_PART = os.environ.get("TEST_PART", "")


def database_url_with_suffix(suffix: str) -> str:
    url = make_url(Settings().database_url)
    part = f"_{TEST_PART}" if TEST_PART else ""
    return url.set(database=f"{url.database}{suffix}{part}").render_as_string(hide_password=False)


def redis_test_url() -> str:
    base, _, _ = Settings().redis_url.rpartition("/")
    return f"{base}/{1 + int(TEST_PART or 0)}"


def recreate_database(url: str) -> None:
    """Drop and create the database in `url`. Refuses anything that is not a test database."""
    name = make_url(url).database
    assert name is not None and "_test" in name

    async def run() -> None:
        # CREATE/DROP DATABASE cannot run inside a transaction.
        engine = create_async_engine(Settings().database_url, isolation_level="AUTOCOMMIT")
        async with engine.connect() as conn:
            await conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
            await conn.execute(text(f'CREATE DATABASE "{name}"'))
        await engine.dispose()

    asyncio.run(run())


def alembic_config(url: str) -> Config:
    config = Config("alembic.ini")
    config.attributes["database_url"] = url
    return config


@pytest.fixture(scope="session")
def test_database_url() -> str:
    url = database_url_with_suffix("_test")
    recreate_database(url)
    command.upgrade(alembic_config(url), "head")
    return url


@asynccontextmanager
async def _running_client(
    settings: Settings, payments: PaymentProvider | None = None
) -> AsyncIterator[AsyncClient]:
    app = create_app(settings, payments)
    # httpx's ASGITransport does not send ASGI lifespan events, so run the lifespan here
    # (it creates and later closes the DB engine and Redis client).
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


class ClientFactory(Protocol):
    def __call__(
        self, settings: Settings, payments: PaymentProvider | None = None
    ) -> AbstractAsyncContextManager[AsyncClient]: ...


@pytest.fixture
def settings(test_database_url: str) -> Settings:
    # Explicit values, so a developer's .env cannot change what the tests check.
    return Settings(
        environment="test",
        database_url=test_database_url,
        redis_url=redis_test_url(),
        db_pool_size=20,
        inventory_strategy="naive",
        naive_race_delay_ms=0,
        payment_provider="mock",  # tests never call Razorpay
        admin_token=SecretStr(ADMIN_TOKEN),
    )


@pytest.fixture
def with_queue(settings: Settings) -> Settings:
    """Waiting rooms on, with a secret made for this test."""
    secret = SecretStr(secrets.token_urlsafe(48))
    return settings.model_copy(update={"waiting_rooms": True, "admission_secret": secret})


@pytest.fixture
async def client(settings: Settings) -> AsyncIterator[AsyncClient]:
    async with _running_client(settings) as c:
        yield c


@pytest.fixture
def client_factory() -> ClientFactory:
    """For tests that need an app with different settings (e.g. a dead dependency)."""
    return _running_client


@pytest.fixture
async def sessionmaker(settings: Settings) -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_engine(settings.database_url, pool_size=settings.db_pool_size)
    yield create_sessionmaker(engine, every_merchant=True)
    await engine.dispose()


@pytest.fixture
async def redis(settings: Settings) -> AsyncIterator[Redis]:
    """Real Redis, with a database number of its own that is emptied for every test."""
    client = create_redis(settings.redis_url)
    await client.flushdb()
    yield client
    await client.aclose()


@pytest.fixture
def redis_lua(redis: Redis) -> RedisLuaStrategy:
    return RedisLuaStrategy(redis, key_retention=timedelta(hours=24), require_persistence=False)


class SaleFactory(Protocol):
    async def __call__(
        self,
        *,
        units: int = ...,
        per_customer_limit: int = ...,
        status: SaleStatus = ...,
        starts_in_s: float = ...,
        ends_in_s: float = ...,
        admit_rate: int | None = ...,
    ) -> uuid.UUID: ...


@pytest.fixture
def make_sale(sessionmaker: async_sessionmaker[AsyncSession]) -> SaleFactory:
    """Creates a sale with its own tenant and product, so tests never share rows."""

    async def make(
        *,
        units: int = 10,
        per_customer_limit: int = 1,
        status: SaleStatus = SaleStatus.LIVE,
        starts_in_s: float = -60,
        ends_in_s: float = 3600,
        admit_rate: int | None = None,  # not None: with a waiting room
    ) -> uuid.UUID:
        tenant_id, product_id, sale_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        now = datetime.now(UTC)
        async with sessionmaker() as session, session.begin():
            session.add(
                Tenant(id=tenant_id, name="t", api_key_hash=tenant_id.hex, rate_limit_per_sec=100)
            )
            await session.flush()
            session.add(
                Product(id=product_id, tenant_id=tenant_id, sku="sku", name="p", price_paise=100)
            )
            await session.flush()
            session.add(
                Sale(
                    id=sale_id,
                    tenant_id=tenant_id,
                    product_id=product_id,
                    total_units=units,
                    per_customer_limit=per_customer_limit,
                    starts_at=now + timedelta(seconds=starts_in_s),
                    ends_at=now + timedelta(seconds=ends_in_s),
                    status=status,
                    waiting_room_enabled=admit_rate is not None,
                    admit_rate_per_sec=admit_rate,
                )
            )
            await session.flush()
            await create_inventory(session, sale_id=sale_id, tenant_id=tenant_id, units=units)
        return sale_id

    return make
