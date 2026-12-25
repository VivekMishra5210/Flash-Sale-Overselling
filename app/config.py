"""Application settings: the only place configuration is read (from env vars / `.env`).

Every variable here is documented in `.env.example`.
"""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
StrategyName = Literal["naive", "local_lock", "pessimistic", "atomic", "optimistic", "redis_lua"]
Environment = Literal["dev", "test", "ci", "prod"]
ProviderName = Literal["mock", "razorpay"]


class Settings(BaseSettings):
    """Typed settings. Defaults match the local Compose stack's published ports, so tests run
    on the host (and in CI against service containers) with no extra setup."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # .env also holds Compose-only variables
        hide_input_in_errors=True,  # an error about a secret must not show it
    )

    environment: Environment = "dev"
    database_url: str = "postgresql+asyncpg://flashguard:flashguard@localhost:5432/flashguard"
    redis_url: str = "redis://localhost:6379/0"
    log_level: LogLevel = "INFO"
    log_json: bool = True

    # Upper bound on transactions running at once in one API container. Keep
    # replicas x (this + 1 for the health checks) + 1 per worker (reconciler: 2)
    # below Postgres's max_connections (100 by default).
    db_pool_size: int = Field(default=20, ge=1)

    inventory_strategy: StrategyName = "naive"
    # Demo only: pause between the naive strategy's check and its write.
    naive_race_delay_ms: int = Field(default=0, ge=0, le=10_000)
    # Attempts per request before answering 409 RESERVATION_CONFLICT, and the longest pause after
    # the first lost attempt (it doubles per loss, up to 100 ms).
    optimistic_max_attempts: int = Field(default=10, ge=1, le=100)
    optimistic_backoff_ms: int = Field(default=5, ge=0, le=100)

    # Workers: pause between ticks, and holds expired per transaction.
    expiry_interval_ms: int = Field(default=1000, ge=10, le=60_000)
    expiry_batch_size: int = Field(default=100, ge=1, le=1000)
    # The stream persister: how far Postgres may lag behind Redis, and events per transaction.
    persister_interval_ms: int = Field(default=100, ge=10, le=60_000)
    persister_batch_size: int = Field(default=500, ge=1, le=2000)
    # The reconciler: how often every sale is checked. A sale that Redis lost is closed until then.
    reconcile_interval_ms: int = Field(default=5000, ge=10, le=600_000)
    # The outbox relay: how often it looks for new events, and events per transaction.
    outbox_interval_ms: int = Field(default=500, ge=10, le=60_000)
    outbox_batch_size: int = Field(default=100, ge=1, le=1000)
    # The admitter: pause between rounds. The rate of a sale does not depend on it.
    admit_interval_ms: int = Field(default=500, ge=10, le=1000)
    scheduler_interval_ms: int = Field(default=1000, ge=10, le=60_000)
    # The expiry worker also deletes idempotency keys older than this. Until then a repeated
    # request gets its original answer.
    idempotency_retention_hours: int = Field(default=24, ge=1)
    idempotency_cleanup_interval_ms: int = Field(default=60_000, ge=10, le=3_600_000)

    # Payments. Only the configured provider's webhook route accepts anything.
    payment_provider: ProviderName = "mock"
    # Per call; there are two attempts. Together they must stay far below the 30 s lease.
    payment_timeout_s: float = Field(default=5, gt=0, le=10)
    # The reconciler asks the provider about unpaid orders whose hold has ended: how old the order
    # must be, and how often it looks for such orders. Between two questions about one order the
    # pause grows with the order's age.
    payment_check_after_s: int = Field(default=60, ge=1, le=3600)
    payment_check_interval_ms: int = Field(default=5000, ge=10, le=600_000)
    mock_payment_url: str = "http://localhost:8001"
    mock_webhook_secret: SecretStr = SecretStr("dev-mock-webhook-secret")

    # All three are required when PAYMENT_PROVIDER=razorpay. The key id is public: the buyer's
    # browser needs it. The webhook secret is only given to the api, the key secret also to the
    # reconciler.
    razorpay_key_id: str = ""
    razorpay_key_secret: SecretStr = SecretStr("")
    razorpay_webhook_secret: SecretStr = SecretStr("")

    # Waiting rooms (ADR-0007). On: the API needs `admission_secret`, at least 32 bytes, the same in
    # every container, and does not start without it. There is no default on purpose.
    waiting_rooms: bool = False
    admission_secret: SecretStr = SecretStr("")
    # Buyers waiting per sale. Made-up customer ids must not fill the Redis that holds the stock.
    queue_max_waiting: int = Field(default=100_000, ge=1, le=1_000_000)

    # Unset or empty = the /admin routes do not exist.
    admin_token: SecretStr | None = None

    @field_validator("admin_token", mode="before")
    @classmethod
    def _empty_token_is_unset(cls, value: object) -> object:
        return None if value == "" else value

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
