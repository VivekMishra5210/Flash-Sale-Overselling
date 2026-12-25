import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import BigInteger, CheckConstraint, DateTime, ForeignKey, Identity, String, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base, one_of


class StreamPosition(Base):
    """How far Postgres has followed the stock of one epoch. Written by `stream_persister` in the
    transaction that applies the events, so whatever the stream has after it is not applied yet."""

    __tablename__ = "stream_positions"

    epoch: Mapped[uuid.UUID] = mapped_column(primary_key=True)
    sale_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales.id"), index=True)
    last_entry_id: Mapped[str] = mapped_column(String(50), server_default="0-0")
    # The Redis process (`run_id`) whose reservations were last compared one by one, and when. A new
    # `run_id` means a restart, after which Redis may have come back with less than it had.
    checked_run_id: Mapped[str | None] = mapped_column(String(64))
    checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DriftKind(StrEnum):
    STOCK_MISSING = "STOCK_MISSING"  # Redis does not have the sale
    REDIS_BEHIND = "REDIS_BEHIND"  # Postgres has applied events that Redis no longer knows
    COUNTERS = "COUNTERS"  # they differ by more than the events still waiting
    RESERVATIONS = "RESERVATIONS"  # Redis lacks a promise, or remembers an older state of it
    SALE_STATUS = "SALE_STATUS"  # LIVE or SOLD_OUT does not fit the stock
    OVERSOLD = "OVERSOLD"  # more units promised than exist


class DriftAction(StrEnum):
    REPAIRED = "REPAIRED"
    REPORTED = "REPORTED"  # nothing was changed
    DISMISSED = "DISMISSED"  # gone when the paused sale was checked again


class DriftReport(Base):
    """What the reconciler found and did. Rows are only added, and an admin reset keeps them."""

    __tablename__ = "drift_reports"
    __table_args__ = (
        CheckConstraint(one_of("kind", DriftKind), name="kind_valid"),
        CheckConstraint(one_of("action", DriftAction), name="action_valid"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    sale_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales.id"), index=True)
    kind: Mapped[str] = mapped_column(String(20))
    action: Mapped[str] = mapped_column(String(20))
    details: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
