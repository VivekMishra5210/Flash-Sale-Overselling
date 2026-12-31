"""Application factory. Run with:

    uvicorn app.main:create_app --factory --workers 1

(always one worker per container; scale with container replicas, see D11 in
docs/decisions).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI

from app.api.admin import router as admin_router
from app.api.deps import Resources
from app.api.health import router as health_router
from app.api.v1.orders import router as orders_router
from app.api.v1.products import router as products_router
from app.api.v1.queue import router as queue_router
from app.api.v1.reservations import router as reservations_router
from app.api.v1.sales import router as sales_router
from app.api.v1.webhooks import router as webhooks_router
from app.config import Settings, get_settings
from app.core.errors import install_error_handlers
from app.core.logging import RequestContextMiddleware, configure_logging
from app.db.redis import create_redis
from app.db.session import create_engine, create_health_engine, create_sessionmaker
from app.observability.metrics import PoolUse, serving
from app.services.payments.base import PaymentProvider
from app.services.payments.factory import create_provider
from app.services.rate_limit import RateLimiter
from app.services.waiting_room import create_waiting_room
from app.strategies.factory import create_strategy

logger = structlog.stdlib.get_logger(__name__)

# Between two statements of a transaction there is never anything slow: the provider is not called
# there, and Redis gets 2 s. So this only ever ends the transactions of a frozen process.
IDLE_IN_TRANSACTION_S = 5


def create_app(
    settings: Settings | None = None, payments: PaymentProvider | None = None
) -> FastAPI:
    """`payments` replaces the configured provider, for tests that run it in the same process."""
    settings = settings or get_settings()
    configure_logging(settings.log_level, settings.log_json)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # Clients are created lazily (no connection yet), so the API starts even if Postgres or
        # Redis is down; /readyz reports that instead of the process crash-looping.
        engine = create_engine(
            settings.database_url,
            pool_size=settings.db_pool_size,
            idle_in_transaction_s=IDLE_IN_TRANSACTION_S,
        )
        health_engine = create_health_engine(settings.database_url)
        redis = create_redis(settings.redis_url)
        provider = payments or create_provider(settings)
        strategy = create_strategy(settings, redis)
        waiting_room = create_waiting_room(settings, redis)
        await strategy.start()
        pool_use = PoolUse(engine, settings.db_pool_size)
        app.state.resources = Resources(
            settings=settings,
            engine=engine,
            health_engine=health_engine,
            sessionmaker=create_sessionmaker(engine),
            redis=redis,
            strategy=strategy,
            payments=provider,
            rate_limiter=RateLimiter(redis),
            waiting_room=waiting_room,
        )
        logger.info(
            "startup",
            environment=settings.environment,
            strategy=settings.inventory_strategy,
            payment_provider=provider.name,
            db_pool_size=settings.db_pool_size,
            naive_race_delay_ms=settings.naive_race_delay_ms,
        )
        try:
            with serving(settings.metrics_port, pool_use):
                yield
        finally:
            await provider.aclose()
            await redis.aclose()
            await engine.dispose()
            await health_engine.dispose()
            logger.info("shutdown")

    app = FastAPI(title="FlashGuard", version="0.1.0", lifespan=lifespan)
    install_error_handlers(app)
    app.add_middleware(RequestContextMiddleware)
    app.include_router(health_router)
    app.include_router(products_router)
    app.include_router(sales_router)
    app.include_router(queue_router)
    app.include_router(reservations_router)
    app.include_router(orders_router)
    app.include_router(webhooks_router)
    if settings.admin_token is not None:
        app.include_router(admin_router)
    return app
