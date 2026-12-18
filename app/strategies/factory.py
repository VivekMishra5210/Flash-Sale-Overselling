"""Builds the strategy named by `INVENTORY_STRATEGY`. One instance per process."""

from app.config import Settings
from app.strategies.base import InventoryStrategy
from app.strategies.naive import NaiveStrategy


def create_strategy(settings: Settings) -> InventoryStrategy:
    # Settings has already rejected unknown names; mypy checks this match is exhaustive.
    match settings.inventory_strategy:
        case "naive":
            return NaiveStrategy(race_delay_ms=settings.naive_race_delay_ms)
