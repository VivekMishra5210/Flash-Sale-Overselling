"""Builds the strategy named by `INVENTORY_STRATEGY`. One instance per process."""

from datetime import timedelta

from redis.asyncio import Redis

from app.config import Settings
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import InventoryStrategy
from app.strategies.local_lock import LocalLockStrategy
from app.strategies.naive import NaiveStrategy
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.pessimistic import PessimisticStrategy
from app.strategies.redis_lua import RedisLuaStrategy


def create_strategy(settings: Settings, redis: Redis) -> InventoryStrategy:
    # Settings has already rejected unknown names; mypy checks this match is exhaustive.
    match settings.inventory_strategy:
        case "naive":
            return NaiveStrategy(race_delay_ms=settings.naive_race_delay_ms)
        case "local_lock":
            return LocalLockStrategy()
        case "pessimistic":
            return PessimisticStrategy()
        case "atomic":
            return AtomicStrategy()
        case "optimistic":
            return OptimisticStrategy(
                max_attempts=settings.optimistic_max_attempts,
                backoff_ms=settings.optimistic_backoff_ms,
            )
        case "redis_lua":
            return RedisLuaStrategy(
                redis,
                key_retention=timedelta(hours=settings.idempotency_retention_hours),
                # Tests and CI use a plain Redis whose data nobody needs after a restart.
                require_persistence=settings.environment in ("dev", "prod"),
            )
