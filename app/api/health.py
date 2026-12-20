"""Liveness and readiness probes.

- `/healthz` (liveness): the process is up and serving. Never touches dependencies, so a database
  outage does not make an orchestrator restart healthy API containers.
- `/readyz` (readiness): Postgres and Redis both answer. Each check has a 1s timeout and they run
  concurrently, so the probe fails fast with 503 instead of hanging when a dependency is down.
  The Postgres check has its own connection: waiting buyers do not make the API "not ready".
"""

import asyncio
from collections.abc import Awaitable, Callable

import structlog
from fastapi import APIRouter
from sqlalchemy import text

from app.api.deps import Resources, ResourcesDep
from app.core.errors import AppError

router = APIRouter(tags=["health"])
logger = structlog.stdlib.get_logger(__name__)

CHECK_TIMEOUT_S = 1.0


async def _check_postgres(resources: Resources) -> None:
    async with resources.health_engine.connect() as conn:
        await conn.execute(text("SELECT 1"))


async def _check_redis(resources: Resources) -> None:
    await resources.redis.ping()


async def _run_check(
    name: str, check: Callable[[Resources], Awaitable[None]], resources: Resources
) -> str | None:
    """Return `name` if the check failed or timed out, else None."""
    try:
        async with asyncio.timeout(CHECK_TIMEOUT_S):
            await check(resources)
    except Exception as exc:  # any failure means "not ready"; the reason goes to the log
        logger.warning("readiness_check_failed", dependency=name, error=repr(exc))
        return name
    return None


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(resources: ResourcesDep) -> dict[str, str]:
    results = await asyncio.gather(
        _run_check("postgres", _check_postgres, resources),
        _run_check("redis", _check_redis, resources),
    )
    failed = [name for name in results if name is not None]
    if failed:
        raise AppError(
            code="DEPENDENCY_UNAVAILABLE",
            status=503,
            title="Service Unavailable",
            detail=f"Dependencies not reachable: {', '.join(failed)}",
            extensions={"failed": failed},
        )
    return {"status": "ready"}
