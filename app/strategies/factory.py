"""Builds the strategy named by `INVENTORY_STRATEGY`. One instance per process."""

from app.config import Settings
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import InventoryStrategy
from app.strategies.local_lock import LocalLockStrategy
from app.strategies.naive import NaiveStrategy
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.pessimistic import PessimisticStrategy


def create_strategy(settings: Settings) -> InventoryStrategy:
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
