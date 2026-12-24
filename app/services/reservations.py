"""Creating and releasing holds. The transactions live here, not in the strategy (ADR-0001)."""

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import assert_never

import structlog
from sqlalchemy import DateTime, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError, Rejection
from app.db.models import Reservation, ReservationStatus, Sale, SaleStatus
from app.schemas.reservations import ReservationResponse
from app.services import idempotency
from app.services.sales import sale_not_found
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


@dataclass(frozen=True, slots=True)
class CreatedReservation:
    reservation: ReservationResponse
    replayed: bool  # an earlier request with the same key created it


async def create_reservation(
    session: AsyncSession,
    strategy: InventoryStrategy,
    *,
    sale_id: uuid.UUID,
    customer_id: str,
    quantity: int,
    idempotency_key: str,
) -> CreatedReservation:
    # Transaction: idempotency key + sale check + counter change + reservation row + stored answer.
    # Any error raised inside the block rolls everything back; leaving it normally commits. The
    # strategy's guard is entered first and left last, so `local_lock` still holds its lock while
    # the commit runs.
    async with strategy.guard(sale_id), session.begin():
        # Times come from the database clock. A hold never outlives its sale.
        ttl = func.make_interval(0, 0, 0, 0, 0, 0, Sale.hold_ttl_seconds)
        row = (
            await session.execute(
                select(
                    Sale,
                    (Sale.starts_at <= func.now()) & (Sale.ends_at > func.now()),
                    func.least(func.now() + ttl, Sale.ends_at, type_=DateTime(timezone=True)),
                ).where(Sale.id == sale_id)
            )
        ).one_or_none()
        if row is None:  # without a sale there is no tenant to store a key for
            raise sale_not_found(sale_id)
        sale, in_window, expires_at = row
        structlog.contextvars.bind_contextvars(sale_id=str(sale.id), tenant_id=str(sale.tenant_id))

        # The key comes before every check on the sale: a buyer whose first answer got lost must
        # still receive it after the sale has sold out or ended.
        outcome = await idempotency.run_in_transaction(
            session,
            idempotency.IdempotentRequest(
                tenant_id=sale.tenant_id,
                customer_id=customer_id,
                key=idempotency_key,
                sale_id=sale.id,
                request_hash=idempotency.hash_request(
                    "POST", f"/v1/sales/{sale.id}/reservations", {"quantity": quantity}
                ),
            ),
            201,
            lambda: _reserve(session, strategy, sale, in_window, expires_at, customer_id, quantity),
            known_rejection=(
                _sold_out() if sale.status == SaleStatus.SOLD_OUT and in_window else None
            ),
        )
    outcome.raise_if_rejected()
    return CreatedReservation(
        ReservationResponse.model_validate(outcome.body), replayed=outcome.replayed
    )


async def _reserve(
    session: AsyncSession,
    strategy: InventoryStrategy,
    sale: Sale,
    in_window: bool,
    expires_at: datetime,
    customer_id: str,
    quantity: int,
) -> ReservationResponse:
    if sale.status != SaleStatus.LIVE or not in_window:
        raise _sale_not_live()
    if sale.stock_epoch is not None:
        # Redis owns this stock, but this process runs a Postgres strategy. The counters in Postgres
        # may be behind, so selling from them could oversell.
        logger.error("wrong_strategy_for_sale", strategy=strategy.name)
        raise StockUnavailable

    command = ReserveCommand(
        sale_id=sale.id,
        tenant_id=sale.tenant_id,
        customer_id=customer_id,
        quantity=quantity,
        reservation_id=uuid.uuid4(),
        expires_at=expires_at,
        per_customer_limit=sale.per_customer_limit,
    )
    result = await strategy.reserve(session, command)
    match result:
        case Reserved():
            return ReservationResponse(
                id=command.reservation_id,
                sale_id=command.sale_id,
                customer_id=command.customer_id,
                quantity=command.quantity,
                status=ReservationStatus.HELD,
                expires_at=command.expires_at,
            )
        case SoldOut():
            raise _sold_out()
        case CustomerLimitReached():
            raise Rejection(
                code="CUSTOMER_LIMIT_REACHED",
                status=409,
                title="Customer limit reached",
                detail=f"At most {sale.per_customer_limit} unit(s) per customer in this sale.",
            )
        case Conflict():
            raise AppError(
                code="RESERVATION_CONFLICT",
                status=409,
                title="Too much contention",
                detail="The reservation lost to concurrent requests; try again.",
                extensions={"retryable": True},
            )
        case SaleClosed():
            raise _sale_not_live()
        case _:
            assert_never(result)


async def release_reservation(
    session: AsyncSession,
    strategy: InventoryStrategy,
    *,
    reservation_id: uuid.UUID,
    customer_id: str,
) -> None:
    """Safe to repeat: a hold that is already released or expired needs nothing more."""
    async with session.begin():
        # Read first, because the guard needs the sale. A hold's sale and customer never change.
        hold = (
            await session.execute(
                select(Reservation.sale_id, Reservation.tenant_id, Reservation.customer_id).where(
                    Reservation.id == reservation_id
                )
            )
        ).one_or_none()
    if hold is None or hold.customer_id != customer_id:  # do not reveal that it exists
        raise reservation_not_found(reservation_id)
    structlog.contextvars.bind_contextvars(sale_id=str(hold.sale_id), tenant_id=str(hold.tenant_id))

    # Transaction: hold status + counters + ledger + sale status.
    async with strategy.guard(hold.sale_id), session.begin():
        if await strategy.release(session, reservation_id):
            return
        status = await session.scalar(
            select(Reservation.status).where(Reservation.id == reservation_id)
        )
        if status == ReservationStatus.CONFIRMED:
            raise AppError(
                code="RESERVATION_NOT_RELEASABLE",
                status=409,
                title="Reservation already paid",
                detail="A confirmed reservation cannot be released.",
            )
        # Otherwise RELEASED, EXPIRED, or overdue: the expiry worker returns that stock.


def reservation_not_found(reservation_id: uuid.UUID) -> AppError:
    return AppError(
        code="RESERVATION_NOT_FOUND",
        status=404,
        title="Reservation not found",
        detail=f"You have no reservation {reservation_id}.",
    )


def _sale_not_live() -> AppError:
    # Not a Rejection: a buyer who was a second early may retry with the same key (D28).
    return AppError(
        code="SALE_NOT_LIVE",
        status=409,
        title="Sale is not live",
        detail="Reservations are only accepted while the sale is running.",
    )


def _sold_out() -> Rejection:
    return Rejection(
        code="SOLD_OUT",
        status=409,
        title="Sold out",
        detail="Not enough units are available.",
    )
