"""FastAPI dependencies. Process-wide resources are created in the app lifespan
(`app/main.py`) and read from `app.state` here."""

import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Annotated

import structlog
from fastapi import Depends, Header, Path, Request
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import Settings
from app.core.errors import AppError
from app.core.security import hash_api_key, tokens_match
from app.db.merchant import allow_all_merchants, limit_to
from app.db.models import Tenant
from app.services.payments.base import PaymentProvider
from app.services.rate_limit import RateLimiter
from app.services.waiting_room import WaitingRoom
from app.strategies.base import InventoryStrategy


@dataclass(frozen=True, slots=True)
class Resources:
    settings: Settings
    engine: AsyncEngine
    health_engine: AsyncEngine
    sessionmaker: async_sessionmaker[AsyncSession]
    redis: Redis
    strategy: InventoryStrategy
    payments: PaymentProvider
    rate_limiter: RateLimiter
    waiting_room: WaitingRoom


def get_resources(request: Request) -> Resources:
    resources = request.app.state.resources
    # `app.state` is untyped; this check gives the type checker (and us) a real guarantee.
    assert isinstance(resources, Resources), "lifespan did not run"
    return resources


ResourcesDep = Annotated[Resources, Depends(get_resources)]


async def get_session(resources: ResourcesDep) -> AsyncIterator[AsyncSession]:
    """One session per request. It does not commit: services open explicit transactions
    (`async with session.begin():`) so transaction boundaries stay visible in service code.

    It cannot touch merchants' tables yet. `get_tenant_id` and `require_admin` open it, and the
    services for buyers and webhooks do it themselves, once they know whose sale it is."""
    async with resources.sessionmaker() as session:
        yield session


SessionDep = Annotated[AsyncSession, Depends(get_session)]


def get_redis(resources: ResourcesDep) -> Redis:
    return resources.redis


def get_strategy(resources: ResourcesDep) -> InventoryStrategy:
    return resources.strategy


def get_waiting_room(resources: ResourcesDep) -> WaitingRoom:
    return resources.waiting_room


def get_payments(resources: ResourcesDep) -> PaymentProvider:
    return resources.payments


def require_admin(
    resources: ResourcesDep,
    session: SessionDep,
    x_admin_token: Annotated[str | None, Header()] = None,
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
    allow_all_merchants(session)


RedisDep = Annotated[Redis, Depends(get_redis)]


async def get_tenant_id(
    resources: ResourcesDep,
    session: SessionDep,
    x_api_key: Annotated[str | None, Header()] = None,
) -> uuid.UUID:
    """The merchant whose key this is. Everything that needs it also counts for its rate limit."""
    tenant = None
    if x_api_key is not None:
        # Its own transaction, finished before the service opens one on the same session.
        async with session.begin():
            tenant = (
                await session.execute(
                    select(Tenant.id, Tenant.rate_limit_per_sec).where(
                        Tenant.api_key_hash == hash_api_key(x_api_key)
                    )
                )
            ).one_or_none()
    if tenant is None:
        raise AppError(code="INVALID_API_KEY", status=401, title="Missing or invalid X-API-Key")
    tenant_id: uuid.UUID = tenant.id
    structlog.contextvars.bind_contextvars(tenant_id=str(tenant_id))
    # After the key, so that nobody can use up another merchant's limit.
    await resources.rate_limiter.check(tenant_id, tenant.rate_limit_per_sec)
    limit_to(session, tenant_id)
    return tenant_id


TenantIdDep = Annotated[uuid.UUID, Depends(get_tenant_id)]
StrategyDep = Annotated[InventoryStrategy, Depends(get_strategy)]
WaitingRoomDep = Annotated[WaitingRoom, Depends(get_waiting_room)]
# Only for sales with a waiting room.
AdmissionTokenDep = Annotated[str | None, Header(alias="X-Admission-Token")]
TicketIdPath = Annotated[str, Path(max_length=64)]
PaymentsDep = Annotated[PaymentProvider, Depends(get_payments)]
# The value ends up in logs and in the database, so only short, plain identifiers are accepted.
CustomerIdDep = Annotated[str, Header(alias="X-Customer-Id", pattern=r"^[A-Za-z0-9._:-]{1,128}$")]
IdempotencyKeyDep = Annotated[str, Header(alias="Idempotency-Key", pattern=r"^[\x21-\x7E]{1,255}$")]
