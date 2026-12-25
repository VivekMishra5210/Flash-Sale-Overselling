import uuid
from typing import Self

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from app.db.models import SaleStatus


class SaleCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: uuid.UUID
    total_units: int = Field(ge=1, le=1_000_000)
    per_customer_limit: int = Field(ge=1, le=1_000_000)
    hold_ttl_seconds: int = Field(default=300, ge=1, le=86_400)
    waiting_room_enabled: bool = False
    admit_rate_per_sec: int | None = Field(default=None, ge=1, le=1_000_000)
    starts_at: AwareDatetime  # a time without an offset is rejected
    ends_at: AwareDatetime

    @model_validator(mode="after")
    def _ends_after_start(self) -> Self:
        if self.ends_at <= self.starts_at:
            raise ValueError("ends_at must be after starts_at")
        if self.waiting_room_enabled and self.admit_rate_per_sec is None:
            raise ValueError("a waiting room needs admit_rate_per_sec")
        return self


class SaleResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    product_id: uuid.UUID
    status: SaleStatus
    total_units: int
    per_customer_limit: int
    hold_ttl_seconds: int
    waiting_room_enabled: bool
    admit_rate_per_sec: int | None
    starts_at: AwareDatetime
    ends_at: AwareDatetime


class ReservationCounts(BaseModel):
    """Number of reservations, not units. Overdue holds count as expired."""

    held: int
    confirmed: int
    released: int
    expired: int


class SaleStats(BaseModel):
    sale_id: uuid.UUID
    status: SaleStatus
    total_units: int
    # Units. An overdue hold stays in `held` until the expiry worker returns its stock.
    available: int
    held: int
    sold: int
    reservations: ReservationCounts
