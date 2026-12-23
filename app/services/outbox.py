import uuid
from enum import StrEnum
from typing import Any

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import OutboxEvent


class OutboxType(StrEnum):
    ORDER_CONFIRMED = "order.confirmed"
    REFUND_REQUIRED = "refund.required"


async def add_order_event(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    order_id: uuid.UUID,
    event_type: OutboxType,
    payload: dict[str, Any],
) -> None:
    """Inside the transaction that makes the change being announced."""
    await session.execute(
        insert(OutboxEvent).values(
            tenant_id=tenant_id,
            aggregate_type="order",
            aggregate_id=order_id,
            event_type=event_type,
            payload={"order_id": str(order_id), **payload},
        )
    )
