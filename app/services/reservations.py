"""Creating holds. The transaction lives here, not in the strategy (ADR-0001)."""

import uuid
from datetime import UTC, datetime, timedelta
from typing import assert_never

import structlog
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import ReservationStatus, Sale, SaleStatus
from app.schemas.reservations import ReservationResponse
from app.services.sales import sale_not_found
from app.strategies.base import (
    Conflict,
    CustomerLimitReached,
    InventoryStrategy,
    ReserveCommand,
    Reserved,
    SoldOut,
)


async def create_reservation(
    session: AsyncSession,
    strategy: InventoryStrategy,
    *,
    sale_id: uuid.UUID,
    customer_id: str,
    quantity: int,
) -> ReservationResponse:
    # Transaction: sale check + counter change + reservation row. Any error raised inside the
    # block rolls everything back; leaving it normally commits. The strategy's guard is entered
    # first and left last, so `local_lock` still holds its lock while the commit runs.
    async with strategy.guard(sale_id), session.begin():
        sale = await session.scalar(select(Sale).where(Sale.id == sale_id))
        if sale is None:
            raise sale_not_found(sale_id)
        structlog.contextvars.bind_contextvars(sale_id=str(sale.id), tenant_id=str(sale.tenant_id))

        now = datetime.now(UTC)
        if sale.status == SaleStatus.SOLD_OUT:
            raise _sold_out()
        if sale.status != SaleStatus.LIVE or not sale.starts_at <= now < sale.ends_at:
            raise AppError(
                code="SALE_NOT_LIVE",
                status=409,
                title="Sale is not live",
                detail="Reservations are only accepted while the sale is running.",
            )

        command = ReserveCommand(
            sale_id=sale.id,
            tenant_id=sale.tenant_id,
            customer_id=customer_id,
            quantity=quantity,
            reservation_id=uuid.uuid4(),
            expires_at=now + timedelta(seconds=sale.hold_ttl_seconds),
            per_customer_limit=sale.per_customer_limit,
        )
        result = await strategy.reserve(session, command)
        match result:
            case Reserved():
                pass
            case SoldOut():
                raise _sold_out()
            case CustomerLimitReached():
                raise AppError(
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
            case _:
                assert_never(result)

    return ReservationResponse(
        id=command.reservation_id,
        sale_id=command.sale_id,
        customer_id=command.customer_id,
        quantity=command.quantity,
        status=ReservationStatus.HELD,
        expires_at=command.expires_at,
    )


def _sold_out() -> AppError:
    return AppError(
        code="SOLD_OUT",
        status=409,
        title="Sold out",
        detail="Not enough units are available.",
    )
