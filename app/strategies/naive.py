"""Naive strategy: check, then act. DELIBERATELY BROKEN; it exists to demonstrate overselling.

Two requests can both read `available = 1` before either writes. Both pass the check in Python,
and both write the values they computed from that stale read (`available = 0, held = held + 1`).
The second write overwrites the first (a "lost update"), so the counters still add up, but two
reservations now exist for one unit.

The write uses absolute values on purpose: that is what "read, compute in Python, save" code does.
With `SET available = available - :q`, Postgres would re-read the row after waiting for its lock
and the CHECK (available >= 0) would reject the extra buyers, hiding the bug behind errors.

The per-customer limit check has the same race.
"""

import asyncio
import uuid

from sqlalchemy import func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import ACTIVE_STATUSES, Inventory, Reservation, ReservationStatus
from app.strategies.base import (
    CustomerLimitReached,
    ReserveCommand,
    Reserved,
    ReserveResult,
    SoldOut,
)


class NaiveStrategy:
    name = "naive"

    def __init__(self, race_delay_ms: int = 0) -> None:
        self._race_delay_s = race_delay_ms / 1000

    async def warm(self, sale_id: uuid.UUID) -> None:
        return None  # nothing to prepare: the inventory row is all it uses

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        # 1. Read. No lock, so any number of transactions can see the same values.
        row = (
            await session.execute(
                select(Inventory.available, Inventory.held).where(
                    Inventory.sale_id == command.sale_id
                )
            )
        ).one()
        already_taken = await session.scalar(
            select(func.coalesce(func.sum(Reservation.quantity), 0)).where(
                Reservation.sale_id == command.sale_id,
                Reservation.customer_id == command.customer_id,
                Reservation.status.in_(ACTIVE_STATUSES),
            )
        )

        # 2. Check, in Python, on values that may already be out of date.
        if row.available < command.quantity:
            return SoldOut()
        if (already_taken or 0) + command.quantity > command.per_customer_limit:
            return CustomerLimitReached()

        if self._race_delay_s > 0:
            await asyncio.sleep(self._race_delay_s)  # demo only: widens the race window

        # 3. Act: overwrite with the values computed from the stale read.
        await session.execute(
            update(Inventory)
            .where(Inventory.sale_id == command.sale_id)
            .values(
                available=row.available - command.quantity,
                held=row.held + command.quantity,
            )
        )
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
        return Reserved()
