"""Async SQLAlchemy engine and session factory.

`expire_on_commit=False`: after commit, ORM objects keep their loaded values instead of being
expired. With async there is no implicit lazy reload, so expired attributes would raise on access.
"""

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)


def create_engine(database_url: str) -> AsyncEngine:
    # Creating the engine does not connect; connections open on first use.
    return create_async_engine(database_url)


def create_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)
