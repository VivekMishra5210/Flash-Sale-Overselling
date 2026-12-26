"""What a payment event means for our order (ADR-0004).

A webhook is a claim, not a command. It may come twice, late, in the wrong order, or not match what
we asked for. Whatever arrives, captured money ends up in one of two places: on a PAID order that
has its units, or on a payment marked REFUND_REQUIRED together with a `refund.required` event.

Lock order: event -> order -> reservation -> inventory -> sale. The order's row lock makes events of
one order wait for each other, so the checks below cannot be overtaken.

With `redis_lua`, Redis sells the units while this transaction is still open. If it then does not
commit, the provider gets no 2xx and sends the event again; the strategy finds the units already
sold to this order, and the second try finishes it (ADR-0002).
"""

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import assert_never

import structlog
from sqlalchemy import DateTime, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.merchant import all_merchants, one_merchant
from app.db.models import (
    Order,
    OrderStatus,
    Payment,
    PaymentStatus,
    ProcessedWebhook,
    Reservation,
    Sale,
    SaleStatus,
)
from app.observability.metrics import PAYMENTS
from app.services.orders import late_reservation_id
from app.services.outbox import OutboxType, add_order_event
from app.services.payments.base import (
    EventKind,
    InvalidSignature,
    InvalidWebhook,
    PaymentEvent,
    PaymentProvider,
)
from app.strategies.base import (
    Conflict,
    CustomerLimitReached,
    InventoryStrategy,
    ReserveCommand,
    Reserved,
    SaleClosed,
    SoldOut,
    StockUnavailable,
)

logger = structlog.stdlib.get_logger(__name__)

UNPAID = (OrderStatus.PENDING_PAYMENT, OrderStatus.FAILED)


class RefundReason(StrEnum):
    MISMATCH = "amount_or_currency_mismatch"
    ALREADY_SETTLED = "order_already_settled"  # paid, or itself waiting for a refund
    SALE_OVER = "sale_over"
    SOLD_OUT = "sold_out"
    CUSTOMER_LIMIT = "customer_limit_reached"


@dataclass(frozen=True, slots=True)
class _LockedOrder:
    id: uuid.UUID
    tenant_id: uuid.UUID
    sale_id: uuid.UUID
    reservation_id: uuid.UUID
    customer_id: str
    amount_paise: int
    currency: str
    status: str


async def receive_webhook(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    *,
    provider_name: str,
    headers: Mapping[str, str],
    body: bytes,
) -> None:
    """Returning means "handled, do not send it again"; raising asks the provider to repeat it."""
    if provider_name != provider.name:  # another provider's secret may be weak or public
        raise AppError(code="NOT_FOUND", status=404, title="Not Found")
    try:
        event = provider.parse_webhook(headers, body)
    except InvalidSignature as exc:
        logger.warning("webhook_signature_invalid", provider=provider.name)
        raise AppError(code="INVALID_SIGNATURE", status=401, title="Invalid signature") from exc
    except InvalidWebhook as exc:
        logger.error("webhook_not_understood", provider=provider.name, error=str(exc))
        raise AppError(code="INVALID_WEBHOOK", status=400, title="Invalid webhook") from exc
    if event is not None:
        await apply_event(session, strategy, provider.name, event)


async def apply_event(
    session: AsyncSession, strategy: InventoryStrategy, provider_name: str, event: PaymentEvent
) -> None:
    log = logger.bind(
        event_id=event.event_id,
        payment_id=event.payment_id,
        provider_order_id=event.provider_order_id,
    )
    # Read first, because the guard needs the sale. An order's sale never changes.
    with all_merchants(session):  # the provider does not name our merchant: it is the order's
        async with session.begin():
            owner = (
                await session.execute(
                    select(Order.sale_id, Order.tenant_id).where(
                        Order.provider == provider_name,
                        Order.provider_order_id == event.provider_order_id,
                    )
                )
            ).one_or_none()
    if owner is None:
        # Money may have moved for something we do not know. Never answer 2xx to that.
        log.error("webhook_for_unknown_order", kind=event.kind)
        PAYMENTS.labels("unknown_order").inc()
        raise AppError(code="ORDER_NOT_FOUND", status=404, title="Unknown provider order")

    # Transaction: event id + payment + order + reservation + counters + ledger + outbox.
    with one_merchant(session, owner.tenant_id):
        await _apply(session, strategy, provider_name, event, owner.sale_id, log)


async def _apply(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider_name: str,
    event: PaymentEvent,
    sale_id: uuid.UUID,
    log: structlog.stdlib.BoundLogger,
) -> None:
    async with strategy.guard(sale_id), session.begin():
        # A concurrent delivery of the same event waits here until this transaction ends.
        new = await session.scalar(
            insert(ProcessedWebhook)
            .values(provider=provider_name, event_id=event.event_id)
            .on_conflict_do_nothing()
            .returning(ProcessedWebhook.event_id)
        )
        if new is None:
            log.info("webhook_repeated")
            PAYMENTS.labels("repeated").inc()
            return
        order = _LockedOrder(
            *(
                await session.execute(
                    select(
                        Order.id,
                        Order.tenant_id,
                        Order.sale_id,
                        Order.reservation_id,
                        Order.customer_id,
                        Order.amount_paise,
                        Order.currency,
                        Order.status,
                    )
                    .where(
                        Order.provider == provider_name,
                        Order.provider_order_id == event.provider_order_id,
                    )
                    .with_for_update()
                )
            ).one()
        )
        if event.kind is EventKind.FAILED:
            # Only a record: the buyer may still pay, even with this same payment. If the payment
            # was captured already, this event is late and changes nothing.
            await _record_payment(session, provider_name, event, order, PaymentStatus.FAILED)
            result = "attempt_failed"
        else:
            result = await _apply_capture(session, strategy, provider_name, event, order)
    PAYMENTS.labels(result).inc()
    log.info("webhook_applied", order_id=str(order.id), result=result)


async def _apply_capture(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider_name: str,
    event: PaymentEvent,
    order: _LockedOrder,
) -> str:
    # The event id is not covered by the signature, so the same payment can come back under a new
    # one. What we already know about the payment decides.
    known = (
        await session.execute(
            select(Payment.order_id, Payment.status).where(
                Payment.provider == provider_name, Payment.provider_payment_id == event.payment_id
            )
        )
    ).one_or_none()
    if known is not None and known.order_id != order.id:
        logger.error("payment_belongs_to_another_order", order_id=str(order.id))
        raise AppError(code="PAYMENT_ORDER_MISMATCH", status=409, title="Payment of another order")
    if known is not None and known.status != PaymentStatus.FAILED:
        return "already_handled"

    reason: RefundReason | None
    if (event.amount_paise, event.currency) != (order.amount_paise, order.currency):
        logger.error(
            "payment_mismatch",
            order_id=str(order.id),
            expected=f"{order.amount_paise} {order.currency}",
            claimed=f"{event.amount_paise} {event.currency}",
        )
        reason = RefundReason.MISMATCH
    elif order.status not in UNPAID:
        reason = RefundReason.ALREADY_SETTLED
    else:
        reservation_id: uuid.UUID | None = order.reservation_id
        reason = None
        if not await strategy.commit_sale(session, order.reservation_id):
            taken = await _take_units_again(session, strategy, order)
            if isinstance(taken, RefundReason):
                reason = taken
            else:
                reservation_id = taken
        if reason is None:
            await _record_payment(session, provider_name, event, order, PaymentStatus.CAPTURED)
            await session.execute(
                update(Order)
                .where(Order.id == order.id)
                .values(status=OrderStatus.PAID, reservation_id=reservation_id, review_reason=None)
                .execution_options(synchronize_session=False)
            )
            await add_order_event(
                session,
                tenant_id=order.tenant_id,
                order_id=order.id,
                event_type=OutboxType.ORDER_CONFIRMED,
                payload={
                    "sale_id": str(order.sale_id),
                    "reservation_id": str(reservation_id),
                    "customer_id": order.customer_id,
                    "amount_paise": order.amount_paise,
                    "currency": order.currency,
                },
            )
            return "paid"

    # Money we cannot accept. It takes no stock, so it has no ledger row (D4).
    await _record_payment(session, provider_name, event, order, PaymentStatus.REFUND_REQUIRED)
    if order.status in UNPAID:
        await session.execute(
            update(Order)
            .where(Order.id == order.id)
            .values(status=OrderStatus.REFUND_REQUIRED, review_reason=None)
            .execution_options(synchronize_session=False)
        )
    await add_order_event(
        session,
        tenant_id=order.tenant_id,
        order_id=order.id,
        event_type=OutboxType.REFUND_REQUIRED,
        payload={
            "provider": provider_name,
            "provider_payment_id": event.payment_id,
            "amount_paise": event.amount_paise,
            "currency": event.currency,
            "reason": reason,
        },
    )
    return f"refund_required:{reason}"


async def _take_units_again(
    session: AsyncSession, strategy: InventoryStrategy, order: _LockedOrder
) -> uuid.UUID | RefundReason:
    """The payment came after the hold ended. Buy the units as a new customer would: same stock,
    same limit. Returns the new, already confirmed reservation. The old one stays as it ended, so
    the ledger shows what really happened."""
    ttl = func.make_interval(0, 0, 0, 0, 0, 0, Sale.hold_ttl_seconds)
    sale = (
        await session.execute(
            select(
                Sale.per_customer_limit,
                Sale.stock_epoch,
                (
                    Sale.status.in_([SaleStatus.LIVE, SaleStatus.SOLD_OUT])
                    & (Sale.ends_at > func.now())
                ).label("is_open"),
                func.least(func.now() + ttl, Sale.ends_at, type_=DateTime(timezone=True)).label(
                    "expires_at"
                ),
                Reservation.quantity,
            )
            .join(Reservation, Reservation.sale_id == Sale.id)
            .where(Reservation.id == order.reservation_id)
        )
    ).one()
    if strategy.in_redis != (sale.stock_epoch is not None):
        # This process does not own the sale's stock, so it cannot tell whether the units are sold.
        logger.error("wrong_strategy_for_sale", strategy=strategy.name)
        raise StockUnavailable
    reservation_id = late_reservation_id(order.id)
    # An earlier delivery may have taken the units in Redis without committing here. That buyer has
    # them, even if the sale has ended since.
    if not sale.is_open and not await strategy.sold_in_redis([reservation_id]):
        return RefundReason.SALE_OVER

    # If the expiry worker has not returned the old hold's units yet, they still look taken, and
    # the buyer would be refused because of their own hold.
    await strategy.expire_hold(session, order.reservation_id)
    command = ReserveCommand(
        sale_id=order.sale_id,
        tenant_id=order.tenant_id,
        customer_id=order.customer_id,
        quantity=sale.quantity,
        reservation_id=reservation_id,
        expires_at=sale.expires_at,
        per_customer_limit=sale.per_customer_limit,
        stock_epoch=sale.stock_epoch,
    )
    result = await strategy.reserve_sold(session, command)
    match result:
        case Reserved():
            return command.reservation_id
        case SoldOut():
            return RefundReason.SOLD_OUT
        case CustomerLimitReached():
            return RefundReason.CUSTOMER_LIMIT
        case SaleClosed():
            return RefundReason.SALE_OVER
        case Conflict():
            # Not a "no": the units may be there. Roll back and let the provider send it again.
            raise AppError(
                code="RESERVATION_CONFLICT",
                status=503,
                title="Too much contention",
                extensions={"retryable": True},
            )
        case _:
            assert_never(result)


async def _record_payment(
    session: AsyncSession,
    provider_name: str,
    event: PaymentEvent,
    order: _LockedOrder,
    status: PaymentStatus,
) -> None:
    """One row per attempt. Only a FAILED attempt can still change; captured money never does."""
    row = insert(Payment).values(
        id=uuid.uuid4(),
        tenant_id=order.tenant_id,
        order_id=order.id,
        provider=provider_name,
        provider_payment_id=event.payment_id,
        amount_paise=event.amount_paise,
        currency=event.currency,
        status=status,
        raw_payload=event.payload,
    )
    await session.execute(
        row.on_conflict_do_update(
            index_elements=[Payment.provider, Payment.provider_payment_id],
            set_={
                "status": row.excluded.status,
                "amount_paise": row.excluded.amount_paise,
                "currency": row.excluded.currency,
                "raw_payload": row.excluded.raw_payload,
                "updated_at": func.now(),
            },
            where=Payment.status == PaymentStatus.FAILED,
        )
    )
