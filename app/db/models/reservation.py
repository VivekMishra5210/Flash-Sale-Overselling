import uuid
from datetime import datetime
from enum import StrEnum

from sqlalchemy import CheckConstraint, ColumnElement, DateTime, ForeignKey, Index, String, func
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base, one_of


class ReservationStatus(StrEnum):
    HELD = "HELD"
    CONFIRMED = "CONFIRMED"
    EXPIRED = "EXPIRED"
    RELEASED = "RELEASED"


class Reservation(Base):
    __tablename__ = "reservations"
    __table_args__ = (
        CheckConstraint("quantity > 0", name="quantity_positive"),
        CheckConstraint(one_of("status", ReservationStatus), name="status_valid"),
        Index("ix_reservations_status_expires_at", "status", "expires_at"),  # expiry scan
        Index("ix_reservations_sale_id_customer_id", "sale_id", "customer_id"),  # customer limit
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    sale_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales.id"))
    customer_id: Mapped[str] = mapped_column(String(128))
    quantity: Mapped[int]
    status: Mapped[str] = mapped_column(String(20))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


# A hold ends at `expires_at` by the database clock, not when the expiry worker marks it. Code that
# reads holds uses these conditions instead of the bare status. `now()` is the start of the
# transaction, so one transaction never changes its mind about a hold.


def hold_is_live() -> ColumnElement[bool]:
    return (Reservation.status == ReservationStatus.HELD) & (Reservation.expires_at > func.now())


def hold_is_overdue() -> ColumnElement[bool]:
    return (Reservation.status == ReservationStatus.HELD) & (Reservation.expires_at <= func.now())


def counts_towards_limit() -> ColumnElement[bool]:
    return (Reservation.status == ReservationStatus.CONFIRMED) | hold_is_live()
