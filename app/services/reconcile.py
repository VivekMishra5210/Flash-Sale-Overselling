"""Pausing a sale whose stock is in Redis, so that nothing can change it (ADR-0006)."""

import uuid
from datetime import datetime

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import Sale


async def pause(
    session: AsyncSession, sale_id: uuid.UUID, stock_epoch: uuid.UUID
) -> datetime | None:
    """From when this returns until `resume`, no reserve, release, checkout or payment of the sale
    commits. Returns the mark that makes the pause ours, or None if the sale has other stock now.

    Pausing again takes over: whoever paused it before can no longer change anything."""
    async with session.begin():
        paused_at: datetime | None = await session.scalar(
            update(Sale)
            .where(Sale.id == sale_id, Sale.stock_epoch == stock_epoch)
            .values(stock_paused_at=func.clock_timestamp())
            .returning(Sale.stock_paused_at)
            .execution_options(synchronize_session=False)
        )
    if paused_at is None:
        return None
    # Newcomers see the mark. Those who looked before it hold FOR KEY SHARE until they commit; this
    # waits for them. Two steps, because newcomers could otherwise keep us waiting for ever.
    async with session.begin():
        await session.execute(select(Sale.id).where(Sale.id == sale_id).with_for_update())
    return paused_at


async def resume(
    session: AsyncSession, sale_id: uuid.UUID, stock_epoch: uuid.UUID, paused_at: datetime
) -> bool:
    """False, changing nothing, if the pause is no longer ours."""
    async with session.begin():
        resumed = await session.scalar(
            update(Sale)
            .where(
                Sale.id == sale_id,
                Sale.stock_epoch == stock_epoch,
                Sale.stock_paused_at == paused_at,
            )
            .values(stock_paused_at=None)
            .returning(Sale.id)
            .execution_options(synchronize_session=False)
        )
    return resumed is not None
