"""Statements shared by the Postgres strategies. Neither one locks or decides anything: whether the
per-customer limit is safe depends on WHEN the strategy calls `customer_units` (ADR-0001)."""

from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import ACTIVE_STATUSES, Reservation, ReservationStatus
from app.strategies.base import ReserveCommand


async def customer_units(session: AsyncSession, command: ReserveCommand) -> int:
    """Units this customer already holds or has bought in this sale."""
    units = await session.scalar(
        select(func.coalesce(func.sum(Reservation.quantity), 0)).where(
            Reservation.sale_id == command.sale_id,
            Reservation.customer_id == command.customer_id,
            Reservation.status.in_(ACTIVE_STATUSES),
        )
    )
    return units or 0


async def insert_hold(session: AsyncSession, command: ReserveCommand) -> None:
    await session.execute(
        insert(Reservation).values(
            id=command.reservation_id,
            tenant_id=command.tenant_id,
            sale_id=command.sale_id,
            customer_id=command.customer_id,
            quantity=command.quantity,
            status=ReservationStatus.HELD,
            expires_at=command.expires_at,
        )
    )
