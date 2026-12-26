"""Pessimistic strategy: lock the inventory row first, then check, then write.

`SELECT ... FOR UPDATE` makes every other buyer of the sale wait until this transaction ends, so
nothing it reads afterwards can change underneath it. Cost: buyers queue on one row, and even a
"sold out" answer has to wait for the lock.
"""

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Inventory
from app.observability.metrics import LOCK_WAIT_SECONDS, timed
from app.strategies.base import (
    CustomerLimitReached,
    ReserveCommand,
    Reserved,
    ReserveResult,
    SoldOut,
)
from app.strategies.postgres import PostgresStrategy
from app.strategies.queries import customer_units, record_hold


class PessimisticStrategy(PostgresStrategy):
    name = "pessimistic"

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        with timed(LOCK_WAIT_SECONDS):
            available = (
                await session.execute(
                    select(Inventory.available)
                    .where(Inventory.sale_id == command.sale_id)
                    .with_for_update()
                )
            ).scalar_one()
        if available < command.quantity:
            return SoldOut()
        # Must be a separate statement after the lock: its new snapshot includes whatever the
        # previous lock holder committed.
        if await customer_units(session, command) + command.quantity > command.per_customer_limit:
            return CustomerLimitReached()

        await session.execute(
            update(Inventory)
            .where(Inventory.sale_id == command.sale_id)
            .values(
                available=Inventory.available - command.quantity,
                held=Inventory.held + command.quantity,
            )
        )
        await record_hold(session, command, available - command.quantity)
        return Reserved()
