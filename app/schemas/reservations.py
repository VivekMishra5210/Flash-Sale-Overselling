import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from app.db.models import ReservationStatus


class ReservationCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    quantity: int = Field(default=1, ge=1, le=1000)


class ReservationResponse(BaseModel):
    id: uuid.UUID
    sale_id: uuid.UUID
    customer_id: str
    quantity: int
    status: ReservationStatus
    expires_at: datetime
