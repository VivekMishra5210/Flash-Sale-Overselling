import pytest
from pydantic import ValidationError

from app.config import Settings


def test_rejects_sync_database_url() -> None:
    with pytest.raises(ValidationError, match="postgresql\\+asyncpg"):
        Settings(database_url="postgresql://u:p@localhost/db")


def test_reads_environment_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("REDIS_URL", "redis://example:6380/2")
    monkeypatch.setenv("LOG_JSON", "false")
    settings = Settings()
    assert settings.redis_url == "redis://example:6380/2"
    assert settings.log_json is False
