"""Reading orders, and closing the unpaid ones. Payments change them in `payments/webhooks.py`."""

import uuid
from typing import Any

import structlog
from sqlalchemy import CursorResult, select, true, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.merchant import all_merchants
from app.db.models import Order, OrderStatus, Reservation, ReservationStatus, Sale
from app.schemas.orders import OrderResponse
from app.strategies.base import InventoryStrategy

logger = structlog.stdlib.get_logger(__name__)

_LATE_RESERVATIONS = uuid.UUID("0f6f1c52-5f0b-4b56-9a43-6d3c0f3a7e11")


def late_reservation_id(order_id: uuid.UUID) -> uuid.UUID:
    """The reservation made when an order is paid after its hold ended. An order needs at most one.
    Always the same id, so a repeated webhook finds the units an interrupted one took in Redis."""
    return uuid.uuid5(_LATE_RESERVATIONS, str(order_id))


async def get_order(
    session: AsyncSession, *, order_id: uuid.UUID, customer_id: str
) -> OrderResponse:
    # Buyers name no merchant. The order's random id and the customer id together are the filter.
    with all_merchants(session):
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


async def fail_unpaid_orders(session: AsyncSession, strategy: InventoryStrategy, limit: int) -> int:
    """Inside the caller's transaction: mark up to `limit` unpaid orders whose hold has ended as
    FAILED; return how many. Only informs the buyer: a payment that still arrives is handled the
    same for a FAILED order. Skips orders that a webhook is working on.

    It goes by how the hold ended, not by its deadline: Redis may have sold a hold just in time
    while Postgres still says HELD, because the payment's transaction did not commit. That order is
    paid, and its next webhook finishes it. The same can happen to a late payment, whose units
    belong to a new reservation. So Redis is asked too; the row locks keep webhooks out while we do
    that."""
    # A process that cannot ask Redis leaves such a sale to one that can.
    can_tell = true() if strategy.in_redis else Sale.stock_epoch.is_(None)
    unpaid = (
        await session.execute(
            select(Order.id, Order.reservation_id)
            .join(Reservation, Reservation.id == Order.reservation_id)
            .join(Sale, Sale.id == Order.sale_id)
            .where(
                can_tell,
                Order.status == OrderStatus.PENDING_PAYMENT,
                Reservation.status.in_([ReservationStatus.EXPIRED, ReservationStatus.RELEASED]),
            )
            .order_by(Order.created_at)
            .limit(limit)
            .with_for_update(of=Order, skip_locked=True)
        )
    ).all()
    late = {late_reservation_id(order.id): order.id for order in unpaid}
    sold = await strategy.sold_in_redis([*late, *(order.reservation_id for order in unpaid)])
    paid = {order.id for order in unpaid if order.reservation_id in sold} | {
        late[reservation_id] for reservation_id in sold if reservation_id in late
    }
    if paid:
        logger.warning("paid_orders_wait_for_their_webhook", count=len(paid))
    failing = [order.id for order in unpaid if order.id not in paid]
    if not failing:
        return 0
    result: CursorResult[Any] = await session.execute(  # type: ignore[assignment]
        update(Order)
        .where(Order.id.in_(failing))
        .values(status=OrderStatus.FAILED)
        .execution_options(synchronize_session=False)
    )
    return result.rowcount
