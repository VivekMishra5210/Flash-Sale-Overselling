from typing import get_args

import pytest
from pydantic import ValidationError

from app.config import Settings, StrategyName
from app.db.redis import create_redis
from app.strategies.factory import create_strategy


def test_rejects_sync_database_url() -> None:
    with pytest.raises(ValidationError, match="postgresql\\+asyncpg"):
        Settings(database_url="postgresql://u:p@localhost/db")


def test_reads_environment_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://example:6380/2")
    monkeypatch.setenv("LOG_JSON", "false")
    settings = Settings()
    assert settings.redis_url == "redis://example:6380/2"
    assert settings.log_json is False


def test_empty_admin_token_means_unset() -> None:
    assert Settings(admin_token="").admin_token is None


def test_unknown_strategy_is_rejected() -> None:
    with pytest.raises(ValidationError):
        Settings(inventory_strategy="nope")


@pytest.mark.parametrize("name", get_args(StrategyName))
def test_factory_builds_the_configured_strategy(name: StrategyName) -> None:
    redis = create_redis("redis://unused")  # does not connect
    assert create_strategy(Settings(inventory_strategy=name), redis).name == name
