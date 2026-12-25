import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, String, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base, one_of


class IdempotencyStatus(StrEnum):
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"


class IdempotencyKey(Base):
    """One client request and, once it is final, the answer to replay (ADR-0003)."""

    __tablename__ = "idempotency_keys"
    __table_args__ = (
        CheckConstraint(one_of("status", IdempotencyStatus), name="status_valid"),
        # A finished request has an answer; an unfinished one has a lease that can run out.
        CheckConstraint(
            "(status = 'COMPLETED') = (response_code IS NOT NULL)", name="completed_has_response"
        ),
        CheckConstraint(
            "(status = 'IN_PROGRESS') = (locked_until IS NOT NULL)", name="in_progress_has_lease"
        ),
        Index(  # finding the proof of a reservation that Redis has lost
            "ix_idempotency_keys_reservation_id",
            "reservation_id",
            postgresql_where=text("reservation_id IS NOT NULL"),
        ),
    )

    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"), primary_key=True)
    customer_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    key: Mapped[str] = mapped_column(String(255), primary_key=True)
    sale_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("sales.id"), index=True)
    request_hash: Mapped[str] = mapped_column(String(64))  # SHA-256, hex
    status: Mapped[str] = mapped_column(String(20))
    # Lease mode of `redis_lua`: the reservation this request makes, saved before Redis is called,
    # so that a retry after a crash finds it. No foreign key: the row may not be in Postgres yet.
    reservation_id: Mapped[uuid.UUID | None]
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    response_code: Mapped[int | None]
    response_body: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        index=True,  # cleanup of old keys
    )
