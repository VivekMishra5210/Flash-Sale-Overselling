"""Starting the payment for a hold: our order, and the provider's order the buyer pays.

The provider call cannot be part of a transaction, so checkout runs under an idempotency lease
(ADR-0003) in separate steps. It can stop after any of them, and doing it all again is safe: a
reservation has one order (UNIQUE), and the provider returns the same order for the same receipt.
"""

import uuid
from dataclasses import dataclass
from typing import Any

import structlog
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError, Rejection
from app.db.merchant import all_merchants, one_merchant
from app.db.models import (
    Order,
    OrderStatus,
    Product,
    Reservation,
    ReservationStatus,
    Sale,
    hold_is_live,
)
from app.schemas.orders import CheckoutResponse
from app.services import idempotency
from app.services.payments.base import PaymentProvider, PaymentProviderError
from app.services.reservations import reservation_not_found
from app.strategies.base import InventoryStrategy

logger = structlog.stdlib.get_logger(__name__)

CURRENCY = "INR"
# Razorpay's minimum: https://razorpay.com/docs/api/orders/create/
MIN_AMOUNT_PAISE = 100


@dataclass(frozen=True, slots=True)
class StartedCheckout:
    checkout: CheckoutResponse
    replayed: bool


@dataclass(frozen=True, slots=True)
class _OpenOrder:
    id: uuid.UUID
    amount_paise: int
    currency: str
    provider: str
    provider_order_id: str | None


async def start_checkout(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    *,
    reservation_id: uuid.UUID,
    customer_id: str,
    idempotency_key: str,
) -> StartedCheckout:
    with all_merchants(session):  # whose reservation is it?
        hold = await _find_hold(session, strategy, reservation_id)
    if hold is None or hold.customer_id != customer_id:
        raise reservation_not_found(reservation_id)
    structlog.contextvars.bind_contextvars(sale_id=str(hold.sale_id), tenant_id=str(hold.tenant_id))
    with one_merchant(session, hold.tenant_id):
        return await _start_checkout(
            session, strategy, provider, reservation_id, customer_id, idempotency_key, hold
        )


async def _find_hold(
    session: AsyncSession, strategy: InventoryStrategy, reservation_id: uuid.UUID
) -> Any:
    async with session.begin():
        # With redis_lua the row may not be in Postgres yet, or not up to date.
        await strategy.persist_hold(session, reservation_id)
        return (
            await session.execute(
                select(
                    Reservation.sale_id,
                    Reservation.tenant_id,
                    Reservation.customer_id,
                    Sale.stock_epoch,
                )
                .join(Sale, Sale.id == Reservation.sale_id)
                .where(Reservation.id == reservation_id)
            )
        ).one_or_none()


async def _start_checkout(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    reservation_id: uuid.UUID,
    customer_id: str,
    idempotency_key: str,
    hold: Any,
) -> StartedCheckout:
    # Transaction 1: the lease.
    lease = await idempotency.acquire_lease(
        session,
        idempotency.IdempotentRequest(
            tenant_id=hold.tenant_id,
            customer_id=customer_id,
            key=idempotency_key,
            sale_id=hold.sale_id,
            request_hash=idempotency.hash_request(
                "POST", f"/v1/reservations/{reservation_id}/checkout", {}
            ),
        ),
    )
    if isinstance(lease, idempotency.Outcome):
        outcome = lease
    else:
        try:
            outcome = await _checkout(
                session, strategy, provider, lease, reservation_id, hold.stock_epoch
            )
        except Exception:
            # Nothing final was decided, so the same key may try again at once.
            await idempotency.abandon_lease(session, lease)
            raise
    outcome.raise_if_rejected()
    return StartedCheckout(CheckoutResponse.model_validate(outcome.body), replayed=outcome.replayed)


async def _checkout(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    lease: idempotency.Lease,
    reservation_id: uuid.UUID,
    stock_epoch: uuid.UUID | None,
) -> idempotency.Outcome:
    # Transaction 2: our order. It exists before the provider's, so a payment can always be traced.
    async with session.begin():
        order = await _find_or_create_order(session, provider, reservation_id)

    # No transaction, and so no database connection, is held during this call.
    provider_order_id = order.provider_order_id if order else None
    if order and provider_order_id is None:
        try:
            provider_order_id = await provider.create_order(
                order.id, order.amount_paise, order.currency
            )
        except PaymentProviderError as exc:
            logger.warning("payment_provider_failed", order_id=str(order.id), error=str(exc))
            raise _provider_unavailable() from exc

    # Transaction 3: the provider's order id and the stored answer, if the lease is still ours.
    async with session.begin():
        return await idempotency.complete_lease(
            session,
            lease,
            201,
            lambda: _finish(
                session, strategy, provider, reservation_id, order, provider_order_id, stock_epoch
            ),
        )


async def _find_or_create_order(
    session: AsyncSession, provider: PaymentProvider, reservation_id: uuid.UUID
) -> _OpenOrder | None:
    """None if the hold is not live, so there is nothing to pay for. `_finish` says why."""
    hold = (
        await session.execute(
            select(
                Reservation.tenant_id,
                Reservation.sale_id,
                Reservation.customer_id,
                (Product.price_paise * Reservation.quantity).label("amount_paise"),
            )
            .join(Sale, Sale.id == Reservation.sale_id)
            .join(Product, Product.id == Sale.product_id)
            .where(Reservation.id == reservation_id, hold_is_live())
        )
    ).one_or_none()
    if hold is None:
        return None
    if hold.amount_paise < MIN_AMOUNT_PAISE:
        raise AppError(
            code="AMOUNT_TOO_SMALL",
            status=422,
            title="Amount too small",
            detail=f"The smallest amount that can be paid is {MIN_AMOUNT_PAISE} paise.",
        )
    # A concurrent checkout of the same hold waits here until the other transaction ends.
    await session.execute(
        insert(Order)
        .values(
            id=uuid.uuid4(),
            tenant_id=hold.tenant_id,
            sale_id=hold.sale_id,
            reservation_id=reservation_id,
            customer_id=hold.customer_id,
            amount_paise=hold.amount_paise,
            currency=CURRENCY,
            provider=provider.name,
            status=OrderStatus.PENDING_PAYMENT,
        )
        .on_conflict_do_nothing(index_elements=[Order.reservation_id])
    )
    row = (
        await session.execute(
            select(
                Order.id,
                Order.amount_paise,
                Order.currency,
                Order.provider,
                Order.provider_order_id,
            ).where(Order.reservation_id == reservation_id)
        )
    ).one()
    if row.provider != provider.name:  # PAYMENT_PROVIDER was changed while the hold was open
        raise _provider_unavailable()
    return _OpenOrder(*row)


async def _finish(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    reservation_id: uuid.UUID,
    order: _OpenOrder | None,
    provider_order_id: str | None,
    stock_epoch: uuid.UUID | None,
) -> CheckoutResponse:
    if order is not None:
        # Saved even if the hold has just ended: it is how a payment finds our order. The first one
        # saved stays, whatever another checkout of the same hold got.
        await session.execute(
            update(Order)
            .where(Order.id == order.id, Order.provider_order_id.is_(None))
            .values(provider_order_id=provider_order_id)
            .execution_options(synchronize_session=False)
        )
    # Again: the hold may have ended during the provider call. After the order, for the lock order.
    await strategy.persist_hold(session, reservation_id)
    hold = (
        await session.execute(
            select(
                Reservation.status,
                Reservation.sale_id,
                Reservation.expires_at,
                hold_is_live().label("live"),
            ).where(Reservation.id == reservation_id)
        )
    ).one()
    # The stock may have been rebuilt during the provider call: this answer is about the old one.
    await strategy.require_open(session, hold.sale_id, stock_epoch)
    if order is None or not hold.live:
        raise _not_payable(hold.status)
    row = (
        await session.execute(
            select(Order.status, Order.provider_order_id).where(Order.id == order.id)
        )
    ).one()
    if row.status != OrderStatus.PENDING_PAYMENT:  # a payment for it had to be refused
        raise Rejection(
            code="ORDER_NOT_PAYABLE",
            status=409,
            title="Order cannot be paid",
            detail="A payment for this order must be refunded first; contact support.",
        )
    return CheckoutResponse(
        id=order.id,
        reservation_id=reservation_id,
        sale_id=hold.sale_id,
        amount_paise=order.amount_paise,
        currency=order.currency,
        status=row.status,
        provider=order.provider,
        provider_order_id=row.provider_order_id,
        provider_key=provider.public_key,
        expires_at=hold.expires_at,
    )


def _not_payable(status: str) -> Rejection:
    if status == ReservationStatus.CONFIRMED:
        return Rejection(
            code="ALREADY_PAID",
            status=409,
            title="Reservation already paid",
            detail="This reservation is paid; there is nothing left to pay.",
        )
    if status == ReservationStatus.RELEASED:
        return Rejection(
            code="HOLD_RELEASED",
            status=410,
            title="Hold released",
            detail="You released this reservation; make a new one.",
        )
    return Rejection(
        code="HOLD_EXPIRED",
        status=410,
        title="Hold expired",
        detail="This reservation was not paid in time; make a new one.",
    )


def _provider_unavailable() -> AppError:
    return AppError(
        code="PAYMENT_PROVIDER_UNAVAILABLE",
        status=503,
        title="Payment provider unavailable",
        detail="The payment could not be started; try again with the same Idempotency-Key.",
        extensions={"retryable": True},
        headers={"Retry-After": "1"},
    )
