"""Application factory. Run with:

    uvicorn app.main:create_app --factory --workers 1

(always one worker per container; scale with container replicas, see CLAUDE.md D11).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI

from app.api.deps import Resources
from app.api.health import router as health_router
from app.config import Settings, get_settings
from app.core.errors import install_error_handlers
from app.core.logging import RequestContextMiddleware, configure_logging
from app.db.redis import create_redis
from app.db.session import create_engine, create_sessionmaker

logger = structlog.stdlib.get_logger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level, settings.log_json)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        # Clients are created lazily (no connection yet), so the API starts even if Postgres or
        # Redis is down; /readyz reports that instead of the process crash-looping.
        engine = create_engine(settings.database_url)
        redis = create_redis(settings.redis_url)
        app.state.resources = Resources(
            engine=engine, sessionmaker=create_sessionmaker(engine), redis=redis
        )
        logger.info("startup", environment=settings.environment)
        try:
            yield
        finally:
            await redis.aclose()
            await engine.dispose()
            logger.info("shutdown")

    app = FastAPI(title="FlashGuard", version="0.1.0", lifespan=lifespan)
    install_error_handlers(app)
    app.add_middleware(RequestContextMiddleware)
    app.include_router(health_router)
    return app
