"""Statements shared by the Postgres strategies.

Lock order, the same everywhere so transactions cannot deadlock (ADR-0005):
reservation -> inventory -> sale.
"""

import uuid
from collections.abc import Sequence
from typing import Any

from sqlalchemy import func, insert, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    InventoryLedger,
    LedgerEvent,
    Reservation,
    ReservationStatus,
    Sale,
    SaleStatus,
    counts_towards_limit,
)
from app.strategies.base import ReserveCommand


async def customer_units(session: AsyncSession, command: ReserveCommand) -> int:
    """Units this customer holds or has bought in this sale. Overdue holds do not count, whether or
    not the expiry worker has got to them. Safe only if called at the right time (ADR-0001)."""
    units = await session.scalar(
        select(func.coalesce(func.sum(Reservation.quantity), 0)).where(
            Reservation.sale_id == command.sale_id,
            Reservation.customer_id == command.customer_id,
            counts_towards_limit(),
        )
    )
    return units or 0


async def record_hold(session: AsyncSession, command: ReserveCommand, remaining: int) -> None:
    """Everything that goes with taking the units. `remaining` is the new `available`."""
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
    await session.execute(
        insert(InventoryLedger).values(
            tenant_id=command.tenant_id,
            sale_id=command.sale_id,
            reservation_id=command.reservation_id,
            event_type=LedgerEvent.RESERVED,
            delta_available=-command.quantity,
            delta_held=command.quantity,
            delta_sold=0,
        )
    )
    if remaining == 0:
        await change_sale_status(session, command.sale_id, SaleStatus.LIVE, SaleStatus.SOLD_OUT)


async def upsert_reservations(session: AsyncSession, rows: Sequence[dict[str, Any]]) -> None:
    """Copies of reservations that Redis owns. Several writers copy the same ones, in any order, so
    a status only moves forward: from HELD to how the hold ended."""
    if not rows:
        return
    insert_ = pg_insert(Reservation).values(sorted(rows, key=lambda row: str(row["id"])))
    await session.execute(
        insert_.on_conflict_do_update(
            index_elements=[Reservation.id],
            set_={"status": insert_.excluded.status, "updated_at": func.now()},
            where=(Reservation.status == ReservationStatus.HELD)
            & (insert_.excluded.status != ReservationStatus.HELD),
        )
    )


async def change_sale_status(
    session: AsyncSession, sale_id: uuid.UUID, expected: SaleStatus, new: SaleStatus
) -> None:
    """Does nothing if the sale is no longer `expected`, so an ENDED sale can never come back."""
    await session.execute(
        update(Sale).where(Sale.id == sale_id, Sale.status == expected).values(status=new)
    )
