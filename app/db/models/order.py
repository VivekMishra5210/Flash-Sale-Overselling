import uuid
from datetime import datetime
from enum import StrEnum
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base, one_of


class OrderStatus(StrEnum):
    PENDING_PAYMENT = "PENDING_PAYMENT"  # failed attempts do not change it (ADR-0004)
    PAID = "PAID"
    FAILED = "FAILED"  # not paid before the hold ended; a late payment may still turn it into PAID
    REFUND_REQUIRED = "REFUND_REQUIRED"  # paid too late and the units are gone


class ReviewReason(StrEnum):
    """Why a person should look at an order that is still unpaid after 48 hours (ADR-0006)."""

    SOLD_WITHOUT_PAYMENT = "sold_without_payment"  # Redis sold the units, the provider has no money
    PROVIDER_SILENT = "provider_silent"  # it could not be asked, so money may have been taken
    NO_PAYMENT_FOUND = "no_payment_found"  # normally a buyer who just did not pay


class PaymentStatus(StrEnum):
    """What happened to the money of one attempt."""

    FAILED = "FAILED"  # no money was taken
    CAPTURED = "CAPTURED"  # money accepted for a PAID order
    REFUND_REQUIRED = "REFUND_REQUIRED"  # money taken that must go back


class Order(Base):
    __tablename__ = "orders"
    __table_args__ = (
        UniqueConstraint("reservation_id"),
        UniqueConstraint("provider", "provider_order_id"),
        CheckConstraint(one_of("status", OrderStatus), name="status_valid"),
        CheckConstraint("amount_paise > 0", name="amount_positive"),
        Index(  # the sweep for unpaid orders whose hold is over
            "ix_orders_pending", "created_at", postgresql_where=text("status = 'PENDING_PAYMENT'")
        ),
        CheckConstraint(
            f"review_reason IS NULL OR {one_of('review_reason', ReviewReason)}",
            name="review_reason_valid",
        ),
        Index(  # the orders the provider is still asked about
            "ix_orders_unsettled",
            "created_at",
            postgresql_where=text(
                "status IN ('PENDING_PAYMENT', 'FAILED') AND review_reason IS NULL"
            ),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    sale_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("sales.id"), index=True)
    reservation_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("reservations.id"))
    customer_id: Mapped[str] = mapped_column(String(128))
    amount_paise: Mapped[int] = mapped_column(BigInteger)
    currency: Mapped[str] = mapped_column(String(3))
    provider: Mapped[str] = mapped_column(String(20))
    provider_order_id: Mapped[str | None] = mapped_column(String(100))
    status: Mapped[str] = mapped_column(String(20))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # When the provider was last asked whether this order was paid after all.
    provider_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    review_reason: Mapped[str | None] = mapped_column(String(40))


class Payment(Base):
    """One payment attempt as reported by the provider. An order can have several."""

    __tablename__ = "payments"
    __table_args__ = (
        UniqueConstraint("provider", "provider_payment_id"),
        CheckConstraint(one_of("status", PaymentStatus), name="status_valid"),
        Index(  # I4, enforced by the database
            "uq_payments_one_captured_per_order",
            "order_id",
            unique=True,
            postgresql_where=text("status = 'CAPTURED'"),
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"))
    order_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("orders.id"), index=True)
    provider: Mapped[str] = mapped_column(String(20))
    provider_payment_id: Mapped[str] = mapped_column(String(100))
    # As claimed by the provider; compared with the order before anything is confirmed.
    amount_paise: Mapped[int] = mapped_column(BigInteger)
    currency: Mapped[str] = mapped_column(String(3))
    status: Mapped[str] = mapped_column(String(20))
    raw_payload: Mapped[dict[str, Any]] = mapped_column(JSONB)  # without contact details
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )


class ProcessedWebhook(Base):
    """The first filter against repeated deliveries. Not the only one: see ADR-0004."""

    __tablename__ = "processed_webhooks"

    provider: Mapped[str] = mapped_column(String(20), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
