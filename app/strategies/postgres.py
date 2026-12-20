"""Returning stock, the same for every Postgres strategy. Only `reserve` differs between them:
giving units back needs no check, so one relative UPDATE is correct whatever `reserve` does.

Exactly one of release and expiry wins a hold: both change its status with a conditional UPDATE
(`WHERE status = 'HELD'`), and stock moves only for the rows that UPDATE returned.
"""

import uuid

from sqlalchemy import ColumnElement, func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    Inventory,
    InventoryLedger,
    LedgerEvent,
    Reservation,
    ReservationStatus,
    SaleStatus,
    hold_is_live,
    hold_is_overdue,
)
from app.strategies.base import InventoryStrategy
from app.strategies.queries import change_sale_status


class PostgresStrategy(InventoryStrategy):
    async def release(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        released = (
            await session.execute(
                update(Reservation)
                .where(Reservation.id == reservation_id, hold_is_live())
                .values(status=ReservationStatus.RELEASED)
                .returning(
                    Reservation.id,
                    Reservation.tenant_id,
                    Reservation.sale_id,
                    Reservation.quantity,
                )
            )
        ).one_or_none()
        if released is None:
            return False
        await self._return_units(
            session,
            released.sale_id,
            released.tenant_id,
            {released.id: released.quantity},
            LedgerEvent.RELEASED,
        )
        return True

    async def sales_with_due_holds(self, session: AsyncSession) -> list[uuid.UUID]:
        return list(
            await session.scalars(select(Reservation.sale_id).where(hold_is_overdue()).distinct())
        )

    async def expire_due(self, session: AsyncSession, sale_id: uuid.UUID, limit: int) -> int:
        # SKIP LOCKED: several workers never wait for, or process, each other's holds. A CTE,
        # because Postgres may run a plain subquery more than once and lock more than `limit` rows.
        # NO KEY: foreign-key checks on a reservation must not make the worker skip it.
        claimed = (
            select(Reservation.id)
            .where(Reservation.sale_id == sale_id, hold_is_overdue())
            .order_by(Reservation.expires_at)
            .limit(limit)
            .with_for_update(skip_locked=True, key_share=True)
            .cte("claimed")
        )
        expired = (
            await session.execute(
                update(Reservation)
                .where(
                    Reservation.id.in_(select(claimed.c.id)),
                    Reservation.status == ReservationStatus.HELD,
                )
                .values(status=ReservationStatus.EXPIRED)
                .returning(Reservation.id, Reservation.tenant_id, Reservation.quantity)
                .execution_options(synchronize_session=False)
            )
        ).all()
        if expired:
            await self._return_units(
                session,
                sale_id,
                expired[0].tenant_id,
                {row.id: row.quantity for row in expired},
                LedgerEvent.EXPIRED,
            )
        return len(expired)

    async def _return_units(
        self,
        session: AsyncSession,
        sale_id: uuid.UUID,
        tenant_id: uuid.UUID,
        holds: dict[uuid.UUID, int],
        event: LedgerEvent,
    ) -> None:
        """`holds` maps reservation id to quantity; the caller has already locked those rows."""
        units = sum(holds.values())
        await session.execute(
            update(Inventory)
            .where(Inventory.sale_id == sale_id)
            .values(
                available=Inventory.available + units,
                held=self._held_after_return(units),
                # Makes a concurrent `optimistic` reserve notice; otherwise it would overwrite
                # these units with the counters it read earlier.
                version=Inventory.version + 1,
            )
        )
        await session.execute(
            insert(InventoryLedger),
            [
                {
                    "tenant_id": tenant_id,
                    "sale_id": sale_id,
                    "reservation_id": reservation_id,
                    "event_type": event,
                    "delta_available": quantity,
                    "delta_held": -quantity,
                    "delta_sold": 0,
                }
                for reservation_id, quantity in holds.items()
            ],
        )
        # After the inventory UPDATE, whose lock waited for any reserve that just set SOLD_OUT.
        await change_sale_status(session, sale_id, SaleStatus.SOLD_OUT, SaleStatus.LIVE)

    def _held_after_return(self, units: int) -> ColumnElement[int]:
        return Inventory.held - units


class UnsafeCountersStrategy(PostgresStrategy):
    """For strategies whose lost updates leave `held` lower than the holds that exist. Without the
    clamp CHECK (held >= 0) would reject their expiry forever, hiding the damage behind errors."""

    def _held_after_return(self, units: int) -> ColumnElement[int]:
        return func.greatest(Inventory.held - units, 0)
