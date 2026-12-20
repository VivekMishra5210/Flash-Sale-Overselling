"""Opening balances. Later ledger rows are written by the strategies, next to the counter change."""

import uuid

from sqlalchemy import insert
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Inventory, InventoryLedger, LedgerEvent


async def create_inventory(
    session: AsyncSession, *, sale_id: uuid.UUID, tenant_id: uuid.UUID, units: int
) -> None:
    """Create the sale's stock and its opening ledger entry, or do nothing if the stock exists."""
    created = await session.scalar(
        pg_insert(Inventory)
        .values(sale_id=sale_id, tenant_id=tenant_id, available=units)
        .on_conflict_do_nothing(index_elements=[Inventory.sale_id])
        .returning(Inventory.sale_id)
    )
    if created is not None:
        await add_opening_balance(session, sale_id=sale_id, tenant_id=tenant_id, units=units)


async def add_opening_balance(
    session: AsyncSession, *, sale_id: uuid.UUID, tenant_id: uuid.UUID, units: int
) -> None:
    await session.execute(
        insert(InventoryLedger).values(
            tenant_id=tenant_id,
            sale_id=sale_id,
            event_type=LedgerEvent.ADJUSTED,
            delta_available=units,
            delta_held=0,
            delta_sold=0,
        )
    )
