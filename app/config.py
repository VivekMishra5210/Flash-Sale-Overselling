"""Application settings: the only place configuration is read (from env vars / `.env`).

Every variable here is documented in `.env.example`.
"""

from functools import lru_cache
from typing import Literal

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
Environment = Literal["dev", "test", "ci", "prod"]


class Settings(BaseSettings):
    """Typed settings. Defaults match the local Compose stack's published ports, so tests run
    on the host (and in CI against service containers) with no extra setup."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # .env also holds Compose-only variables
    )

    environment: Environment = "dev"
    database_url: str = "postgresql+asyncpg://flashguard:flashguard@localhost:5432/flashguard"
    redis_url: str = "redis://localhost:6379/0"
    log_level: LogLevel = "INFO"
    log_json: bool = True

    @field_validator("database_url")
    @classmethod
    def _require_asyncpg(cls, value: str) -> str:
        # The whole app is async; a sync driver URL would fail later and less clearly.
        if not value.startswith("postgresql+asyncpg://"):
            raise ValueError("DATABASE_URL must use the postgresql+asyncpg:// scheme")
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()
