import uuid
from datetime import datetime

from pydantic import BaseModel

from app.db.models import OrderStatus


class OrderResponse(BaseModel):
    id: uuid.UUID
    reservation_id: uuid.UUID  # a late payment can move the order to a new reservation
    sale_id: uuid.UUID
    amount_paise: int
    currency: str
    status: OrderStatus


class CheckoutResponse(OrderResponse):
    """What the buyer's browser needs to pay."""

    provider: str
    provider_order_id: str
    provider_key: str | None  # public; identifies the merchant in the provider's checkout
    expires_at: datetime  # of the hold: pay before this
