import uuid
from datetime import datetime
from enum import StrEnum

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    String,
    func,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base, one_of


class LedgerEvent(StrEnum):
    RESERVED = "RESERVED"
    RELEASED = "RELEASED"
    EXPIRED = "EXPIRED"
    SOLD = "SOLD"
    ADJUSTED = "ADJUSTED"  # opening balance, or a correction


class InventoryLedger(Base):
    """Append-only: one row per change to a sale's counters, written in the same transaction as the
    change. Summing the deltas of a sale gives its `inventory` row (I5)."""

    __tablename__ = "inventory_ledger"
    __table_args__ = (
        CheckConstraint(one_of("event_type", LedgerEvent), name="event_type_valid"),
        # Only adjustments are not about one reservation.
        CheckConstraint(
            "reservation_id IS NOT NULL OR event_type = 'ADJUSTED'", name="reservation_present"
        ),
        # Each thing happens to a reservation once. `stream_persister` relies on it: an event it
        # reads twice finds its row and moves no stock.
        Index(
            "uq_inventory_ledger_reservation_id_event_type",
            "reservation_id",
            "event_type",
            unique=True,
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    sale_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales.id"), index=True)
    reservation_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("reservations.id"))
    event_type: Mapped[str] = mapped_column(String(20))
    delta_available: Mapped[int]
    delta_held: Mapped[int]
    delta_sold: Mapped[int]
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
