"""Atomic strategy: check and decrement in one conditional UPDATE.

If another buyer holds the row, Postgres waits for them and then re-checks `available >= :q`
against the committed row, so the check can never use a stale value.

The per-customer limit must NOT become a subquery in that WHERE clause. After the wait Postgres
re-reads only the inventory row; the subquery would still use the statement's old snapshot of
`reservations`, and one customer could pass the limit twice. The UPDATE is therefore used as the
lock, and the limit is checked by the next statement, which gets a fresh snapshot.
"""

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Inventory
from app.strategies.base import (
    CustomerLimitReached,
    ReserveCommand,
    Reserved,
    ReserveResult,
    SoldOut,
)
from app.strategies.postgres import PostgresStrategy
from app.strategies.queries import customer_units, record_hold


class AtomicStrategy(PostgresStrategy):
    name = "atomic"

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        remaining = await session.scalar(
            update(Inventory)
            .where(
                Inventory.sale_id == command.sale_id,
                Inventory.available >= command.quantity,
            )
            .values(
                available=Inventory.available - command.quantity,
                held=Inventory.held + command.quantity,
            )
            .returning(Inventory.available)
        )
        if remaining is None:
            return SoldOut()

        if await customer_units(session, command) + command.quantity > command.per_customer_limit:
            # Give the units back here instead of relying on the caller to roll back: "or change
            # nothing" is part of the interface, and Phase 4 commits rejections (stored responses).
            await session.execute(
                update(Inventory)
                .where(Inventory.sale_id == command.sale_id)
                .values(
                    available=Inventory.available + command.quantity,
                    held=Inventory.held - command.quantity,
                )
            )
            return CustomerLimitReached()

        await record_hold(session, command, remaining)
        return Reserved()
