"""FastAPI dependencies. Process-wide resources are created in the app lifespan
(`app/main.py`) and read from `app.state` here."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Header, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import Settings
from app.core.errors import AppError
from app.core.security import tokens_match
from app.strategies.base import InventoryStrategy


@dataclass(frozen=True, slots=True)
class Resources:
    settings: Settings
    engine: AsyncEngine
    health_engine: AsyncEngine
    sessionmaker: async_sessionmaker[AsyncSession]
    redis: Redis
    strategy: InventoryStrategy


def get_resources(request: Request) -> Resources:
    resources = request.app.state.resources
    # `app.state` is untyped; this check gives the type checker (and us) a real guarantee.
    assert isinstance(resources, Resources), "lifespan did not run"
    return resources


ResourcesDep = Annotated[Resources, Depends(get_resources)]


async def get_session(resources: ResourcesDep) -> AsyncIterator[AsyncSession]:
    """One session per request. It does not commit: services open explicit transactions
    (`async with session.begin():`) so transaction boundaries stay visible in service code."""
    async with resources.sessionmaker() as session:
        yield session


def get_redis(resources: ResourcesDep) -> Redis:
    return resources.redis


def get_strategy(resources: ResourcesDep) -> InventoryStrategy:
    return resources.strategy


def require_admin(
    resources: ResourcesDep, x_admin_token: Annotated[str | None, Header()] = None
) -> None:
    expected = resources.settings.admin_token
    if (
        expected is None
        or x_admin_token is None
        or not tokens_match(x_admin_token, expected.get_secret_value())
    ):
        raise AppError(
            code="INVALID_ADMIN_TOKEN", status=401, title="Missing or invalid X-Admin-Token"
        )


SessionDep = Annotated[AsyncSession, Depends(get_session)]
RedisDep = Annotated[Redis, Depends(get_redis)]
StrategyDep = Annotated[InventoryStrategy, Depends(get_strategy)]
# The value ends up in logs and in the database, so only short, plain identifiers are accepted.
CustomerIdDep = Annotated[str, Header(alias="X-Customer-Id", pattern=r"^[A-Za-z0-9._:-]{1,128}$")]
