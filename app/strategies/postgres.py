"""Ending a hold (release, expiry, payment), the same for every Postgres strategy. Only `reserve`
differs: these need no check, so one relative UPDATE is correct whatever `reserve` does.

Exactly one of them wins a hold: all change its status with a conditional UPDATE
(`WHERE status = 'HELD'`), and stock moves only for the rows that UPDATE returned.

All of them skip sales whose stock Redis owns. Postgres has copies of those holds, and a worker that
runs with the wrong strategy must not end them.
"""

import uuid

from sqlalchemy import ColumnElement, Row, exists, func, insert, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    Inventory,
    InventoryLedger,
    LedgerEvent,
    Reservation,
    ReservationStatus,
    Sale,
    SaleStatus,
    hold_is_live,
    hold_is_overdue,
)
from app.strategies.base import InventoryStrategy, UnitsLeft
from app.strategies.queries import change_sale_status


def in_postgres() -> ColumnElement[bool]:
    return exists().where(Sale.id == Reservation.sale_id, Sale.stock_epoch.is_(None))


class PostgresStrategy(InventoryStrategy):
    async def release(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        return await self._end_hold(
            session,
            reservation_id,
            hold_is_live(),
            ReservationStatus.RELEASED,
            LedgerEvent.RELEASED,
        )

    async def expire_hold(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        return await self._end_hold(
            session,
            reservation_id,
            hold_is_overdue(),
            ReservationStatus.EXPIRED,
            LedgerEvent.EXPIRED,
        )

    async def _end_hold(
        self,
        session: AsyncSession,
        reservation_id: uuid.UUID,
        condition: ColumnElement[bool],
        status: ReservationStatus,
        event: LedgerEvent,
    ) -> bool:
        ended = await self._change_status(session, reservation_id, condition, status)
        if ended is None:
            return False
        await self._return_units(
            session, ended.sale_id, ended.tenant_id, {ended.id: ended.quantity}, event
        )
        return True

    async def commit_sale(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        sold = await self._change_status(
            session, reservation_id, hold_is_live(), ReservationStatus.CONFIRMED
        )
        if sold is None:
            return False
        await session.execute(
            update(Inventory)
            .where(Inventory.sale_id == sold.sale_id)
            .values(
                held=self._held_after_removing(sold.quantity),
                sold=Inventory.sold + sold.quantity,
                # A concurrent `optimistic` reserve must notice: it writes `held` as well.
                version=Inventory.version + 1,
            )
        )
        await session.execute(
            insert(InventoryLedger).values(
                tenant_id=sold.tenant_id,
                sale_id=sold.sale_id,
                reservation_id=sold.id,
                event_type=LedgerEvent.SOLD,
                delta_available=0,
                delta_held=-sold.quantity,
                delta_sold=sold.quantity,
            )
        )
        return True

    async def _change_status(
        self,
        session: AsyncSession,
        reservation_id: uuid.UUID,
        condition: ColumnElement[bool],
        status: ReservationStatus,
    ) -> Row[uuid.UUID, uuid.UUID, uuid.UUID, int] | None:
        """Whoever gets a row back owns the change; everyone else gets None."""
        return (
            await session.execute(
                update(Reservation)
                .where(Reservation.id == reservation_id, condition, in_postgres())
                .values(status=status)
                .returning(
                    Reservation.id,
                    Reservation.tenant_id,
                    Reservation.sale_id,
                    Reservation.quantity,
                )
                .execution_options(synchronize_session=False)
            )
        ).one_or_none()

    async def units_left(self, session: AsyncSession, sale_id: uuid.UUID) -> UnitsLeft | None:
        row = (
            await session.execute(
                select(Inventory.available, Inventory.held)
                .join(Sale, Sale.id == Inventory.sale_id)
                .where(Inventory.sale_id == sale_id, Sale.stock_epoch.is_(None))
            )
        ).one_or_none()
        return UnitsLeft(row.available, row.held) if row else None

    async def sales_with_due_holds(self, session: AsyncSession) -> list[uuid.UUID]:
        return list(
            await session.scalars(
                select(Reservation.sale_id).where(hold_is_overdue(), in_postgres()).distinct()
            )
        )

    async def expire_due(self, session: AsyncSession, sale_id: uuid.UUID, limit: int) -> int:
        # SKIP LOCKED: several workers never wait for, or process, each other's holds. A CTE,
        # because Postgres may run a plain subquery more than once and lock more than `limit` rows.
        # NO KEY: foreign-key checks on a reservation must not make the worker skip it.
        claimed = (
            select(Reservation.id)
            .where(Reservation.sale_id == sale_id, hold_is_overdue(), in_postgres())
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
                held=self._held_after_removing(units),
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

    def _held_after_removing(self, units: int) -> ColumnElement[int]:
        return Inventory.held - units


class UnsafeCountersStrategy(PostgresStrategy):
    """For strategies whose lost updates leave `held` lower than the holds that exist. Without the
    clamp CHECK (held >= 0) would reject their expiry forever, hiding the damage behind errors."""

    loses_updates = True

    def _held_after_removing(self, units: int) -> ColumnElement[int]:
        return func.greatest(Inventory.held - units, 0)
