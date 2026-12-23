"""Reading orders."""

import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import Order
from app.schemas.orders import OrderResponse


async def get_order(
    session: AsyncSession, *, order_id: uuid.UUID, customer_id: str
) -> OrderResponse:
    async with session.begin():
        order = await session.scalar(
            select(Order).where(Order.id == order_id, Order.customer_id == customer_id)
        )
    if order is None:  # someone else's order gets the same answer: do not reveal that it exists
        raise AppError(
            code="ORDER_NOT_FOUND",
            status=404,
            title="Order not found",
            detail=f"You have no order {order_id}.",
        )
    return OrderResponse.model_validate(order, from_attributes=True)
