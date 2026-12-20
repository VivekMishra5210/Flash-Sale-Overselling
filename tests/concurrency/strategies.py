"""The strategies under test. One instance stands for one process."""

from collections.abc import Callable

import pytest

from app.strategies.atomic import AtomicStrategy
from app.strategies.base import InventoryStrategy
from app.strategies.local_lock import LocalLockStrategy
from app.strategies.optimistic import OptimisticStrategy
from app.strategies.pessimistic import PessimisticStrategy

StrategyBuilder = Callable[[], InventoryStrategy]


def optimistic() -> OptimisticStrategy:
    return OptimisticStrategy(max_attempts=10, backoff_ms=5)


DB_STRATEGIES = [
    pytest.param(PessimisticStrategy, id="pessimistic"),
    pytest.param(AtomicStrategy, id="atomic"),
    pytest.param(optimistic, id="optimistic"),
]
# The delay is one that makes the unlocked code oversell.
ALL_CORRECT = [
    pytest.param(lambda: LocalLockStrategy(race_delay_ms=5), id="local_lock"),
    *DB_STRATEGIES,
]
