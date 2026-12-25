"""Asking the provider about orders whose webhook may never come (ADR-0006).

Webhooks get lost, and a hold that Redis sold may wait for one for ever. So every unpaid order whose
hold is over is asked about, for 48 hours, with growing pauses. What the provider answers goes
through `webhooks.apply_event`, like a webhook: same row locks, same checks. If both come at once,
one waits and then finds the work done.

An order that is still unpaid after 48 hours is marked for a person. Its units stay as they are: if
Redis sold them, a correctly signed webhook once said they were paid.
"""

import asyncio
from collections.abc import Sequence
from datetime import timedelta

import structlog
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import (
    InventoryLedger,
    LedgerEvent,
    Order,
    Reservation,
    ReservationStatus,
    ReviewReason,
    Sale,
)
from app.services.orders import late_reservation_id
from app.services.payments.base import PaymentEvent, PaymentProvider, PaymentProviderError
from app.services.payments.webhooks import UNPAID, apply_event
from app.strategies.base import InventoryStrategy

logger = structlog.stdlib.get_logger(__name__)

GIVE_UP_AFTER = timedelta(hours=48)
LONGEST_PAUSE = timedelta(hours=6)
AT_ONCE = 10  # questions to the provider at the same time


async def ask(
    provider: PaymentProvider, provider_order_ids: Sequence[str], *, within_s: float | None = None
) -> dict[str, list[PaymentEvent] | None]:
    """The captured payments of each order; None where the provider gave no usable answer in time.
    Never call this with a transaction open."""
    free = asyncio.Semaphore(AT_ONCE)

    async def one(provider_order_id: str) -> list[PaymentEvent]:
        async with free:
            return await provider.captured_payments(provider_order_id)

    questions = {id_: asyncio.create_task(one(id_)) for id_ in provider_order_ids}
    answers: dict[str, list[PaymentEvent] | None] = dict.fromkeys(provider_order_ids)
    if not questions:
        return answers
    try:
        await asyncio.wait(questions.values(), timeout=within_s)
        for id_, question in questions.items():
            if not question.done():
                continue
            try:
                answers[id_] = question.result()
            except PaymentProviderError as exc:
                logger.warning("provider_not_asked", provider_order_id=id_, error=str(exc))
    finally:
        for question in questions.values():
            question.cancel()
        await asyncio.gather(*questions.values(), return_exceptions=True)
    return answers


async def ask_about_unpaid_orders(
    session: AsyncSession,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    *,
    check_after: timedelta,
    limit: int = AT_ONCE,
) -> int:
    """Ask about up to `limit` orders that are due. Returns how many were due."""
    sold = (
        select(InventoryLedger.id)
        .where(
            InventoryLedger.reservation_id == Order.reservation_id,
            InventoryLedger.event_type == LedgerEvent.SOLD,
        )
        .exists()
    )
    # The pause doubles with the order's age: asked at 1, 2, 4, 8 ... minutes.
    pause = func.least(
        func.greatest(check_after, Order.provider_checked_at - Order.created_at), LONGEST_PAUSE
    )
    async with session.begin():
        due = (
            await session.execute(
                select(
                    Order.id,
                    Order.provider_order_id,
                    Order.reservation_id,
                    (Order.created_at <= func.now() - GIVE_UP_AFTER).label("last_time"),
                    sold.label("sold"),
                )
                .join(Reservation, Reservation.id == Order.reservation_id)
                .join(Sale, Sale.id == Order.sale_id)
                .where(
                    Order.status.in_(UNPAID),
                    Order.review_reason.is_(None),
                    Order.provider == provider.name,
                    Order.provider_order_id.is_not(None),  # without one the buyer could not pay
                    Order.created_at <= func.now() - check_after,
                    Order.provider_checked_at.is_(None)
                    | (Order.provider_checked_at <= func.now() - pause),
                    (Reservation.status != ReservationStatus.HELD)
                    | (Reservation.expires_at <= func.now())
                    | sold,
                    # Only a process that owns the sale's stock can finish the order.
                    Sale.stock_epoch.is_not(None)
                    if strategy.in_redis
                    else Sale.stock_epoch.is_(None),
                )
                .order_by(Order.provider_checked_at.asc().nulls_first(), Order.created_at)
                .limit(limit)
                .with_for_update(of=Order, skip_locked=True)
            )
        ).all()
        # Noted before we ask: another reconciler leaves these alone, and if we die, they are asked
        # about again after the pause.
        await session.execute(
            update(Order)
            .where(Order.id.in_([order.id for order in due]))
            .values(provider_checked_at=func.now())
            .execution_options(synchronize_session=False)
        )

    answers = await ask(provider, [order.provider_order_id for order in due])
    for order in due:
        payments = answers[order.provider_order_id]
        for payment in payments or []:
            logger.warning("payment_found_by_asking", order_id=str(order.id))
            try:
                await apply_event(session, strategy, provider.name, payment)
            except AppError as exc:
                # The stock is paused, or there is too much contention. The money is not forgotten:
                # the order stays unpaid and is asked about again.
                logger.warning("found_payment_not_applied", order_id=str(order.id), code=exc.code)
        if order.last_time and not payments:
            if payments is None:
                reason = ReviewReason.PROVIDER_SILENT
            elif order.sold or await strategy.sold_in_redis(
                [order.reservation_id, late_reservation_id(order.id)]
            ):
                reason = ReviewReason.SOLD_WITHOUT_PAYMENT
            else:
                reason = ReviewReason.NO_PAYMENT_FOUND
            await _mark_for_review(session, order.id, reason)
    return len(due)


async def _mark_for_review(session: AsyncSession, order_id: object, reason: ReviewReason) -> None:
    async with session.begin():
        marked = await session.scalar(
            update(Order)
            .where(Order.id == order_id, Order.status.in_(UNPAID))
            .values(review_reason=reason)
            .returning(Order.id)
            .execution_options(synchronize_session=False)
        )
    if marked is not None:
        log = logger.info if reason is ReviewReason.NO_PAYMENT_FOUND else logger.error
        log("order_needs_review", order_id=str(order_id), reason=reason)
