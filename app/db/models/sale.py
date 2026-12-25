import uuid
from datetime import datetime
from enum import StrEnum

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, String, text
from sqlalchemy.orm import Mapped, mapped_column

from app.db.models.base import Base, one_of


class SaleStatus(StrEnum):
    SCHEDULED = "SCHEDULED"
    WARMING = "WARMING"
    LIVE = "LIVE"
    SOLD_OUT = "SOLD_OUT"
    ENDED = "ENDED"


class Sale(Base):
    __tablename__ = "sales"
    __table_args__ = (
        CheckConstraint("total_units > 0", name="total_units_positive"),
        CheckConstraint("per_customer_limit > 0", name="per_customer_limit_positive"),
        CheckConstraint("hold_ttl_seconds > 0", name="hold_ttl_positive"),
        CheckConstraint("ends_at > starts_at", name="ends_after_start"),
        CheckConstraint(
            "NOT waiting_room_enabled OR coalesce(admit_rate_per_sec, 0) > 0",
            name="waiting_room_has_rate",
        ),
        CheckConstraint(one_of("status", SaleStatus), name="status_valid"),
    )

    id: Mapped[uuid.UUID] = mapped_column(primary_key=True, default=uuid.uuid4)
    tenant_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("tenants.id"), index=True)
    product_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("products.id"))
    total_units: Mapped[int]
    per_customer_limit: Mapped[int]
    hold_ttl_seconds: Mapped[int] = mapped_column(server_default=text("300"))
    waiting_room_enabled: Mapped[bool] = mapped_column(server_default=text("false"))
    admit_rate_per_sec: Mapped[int | None]
    starts_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ends_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(20), server_default=SaleStatus.SCHEDULED.value)
    # Set while Redis owns this sale's stock (`redis_lua`): the Postgres strategies then leave the
    # sale alone. Part of every Redis key name and stream event. A reset gives a new one, so nothing
    # from before it can touch the new stock (ADR-0002).
    stock_epoch: Mapped[uuid.UUID | None]
    # Set while the reconciler checks or rebuilds this stock (ADR-0006). Nothing is sold, paid or
    # released meanwhile. Its value also says whose pause it is.
    stock_paused_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
