"""Reading orders, and closing the unpaid ones. Payments change them in `payments/webhooks.py`."""

import uuid

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import Order, OrderStatus, Reservation, hold_is_live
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


async def fail_unpaid_orders(session: AsyncSession, limit: int) -> int:
    """Inside the caller's transaction: mark up to `limit` unpaid orders whose hold is over as
    FAILED; return how many. Only informs the buyer: a payment that still arrives is handled the
    same for a FAILED order. Skips orders that a webhook is working on."""
    unpaid = (
        select(Order.id)
        .join(Reservation, Reservation.id == Order.reservation_id)
        .where(Order.status == OrderStatus.PENDING_PAYMENT, ~hold_is_live())
        .order_by(Order.created_at)
        .limit(limit)
        .with_for_update(of=Order, skip_locked=True)
        .cte("unpaid")
    )
    failed = await session.execute(
        update(Order)
        .where(Order.id.in_(select(unpaid)))
        .values(status=OrderStatus.FAILED)
        .returning(Order.id)
        .execution_options(synchronize_session=False)
    )
    return len(failed.all())
