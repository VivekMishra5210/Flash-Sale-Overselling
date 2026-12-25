"""Async SQLAlchemy engine and session factory.

`expire_on_commit=False`: after commit, ORM objects keep their loaded values instead of being
expired. With async there is no implicit lazy reload, so expired attributes would raise on access.
"""

from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.db.merchant import ALL_MERCHANTS, SCOPE, MerchantSession


def create_engine(
    database_url: str, pool_size: int, *, idle_in_transaction_s: float | None = None
) -> AsyncEngine:
    """Creating the engine does not connect; connections open on first use.

    `max_overflow=0` makes `pool_size` the exact maximum, so it is the number of transactions one
    API container can run at once. Further requests wait for a free connection (SQLAlchemy's
    default 30s, then an error).

    `idle_in_transaction_s`: how long Postgres waits for the next statement of an open transaction
    before it ends the connection. A frozen process would otherwise keep its row locks, and every
    other container would wait for the stock of that sale."""
    connect_args = {}
    if idle_in_transaction_s is not None:
        milliseconds = str(int(idle_in_transaction_s * 1000))
        connect_args["server_settings"] = {"idle_in_transaction_session_timeout": milliseconds}
    return create_async_engine(
        database_url, pool_size=pool_size, max_overflow=0, connect_args=connect_args
    )


def create_health_engine(database_url: str) -> AsyncEngine:
    """One connection reserved for /readyz, so a full request pool does not look like Postgres being
    down (D22). `pool_pre_ping` replaces a connection that died with a Postgres restart, instead of
    reporting one false failure after Postgres is back."""
    return create_async_engine(database_url, pool_size=1, max_overflow=0, pool_pre_ping=True)


def create_sessionmaker(
    engine: AsyncEngine, *, every_merchant: bool = False
) -> async_sessionmaker[AsyncSession]:
    """Its sessions refuse merchants' tables until they are given a merchant (app/db/merchant.py).
    `every_merchant`: they see everything. For workers and tools, never for the API."""
    return async_sessionmaker(
        engine,
        expire_on_commit=False,
        sync_session_class=MerchantSession,
        info={SCOPE: ALL_MERCHANTS} if every_merchant else {},
    )


def every_merchant_session(bind: AsyncEngine | AsyncConnection) -> AsyncSession:
    """One session that sees everything, for the reconciler."""
    return AsyncSession(
        bind,
        expire_on_commit=False,
        sync_session_class=MerchantSession,
        info={SCOPE: ALL_MERCHANTS},
    )
