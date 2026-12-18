"""FastAPI dependencies. Process-wide resources are created in the app lifespan
(`app/main.py`) and read from `app.state` here."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


@dataclass(frozen=True, slots=True)
class Resources:
    engine: AsyncEngine
    sessionmaker: async_sessionmaker[AsyncSession]
    redis: Redis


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


SessionDep = Annotated[AsyncSession, Depends(get_session)]
RedisDep = Annotated[Redis, Depends(get_redis)]
