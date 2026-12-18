"""Sale operations. Phase 1 only has the admin reset; creation and lifecycle arrive in Phase 3."""

import uuid

from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.models import Inventory, Reservation, Sale, SaleStatus


def sale_not_found(sale_id: uuid.UUID) -> AppError:
    return AppError(
        code="SALE_NOT_FOUND", status=404, title="Sale not found", detail=f"No sale {sale_id}."
    )


async def reset_sale(session: AsyncSession, sale_id: uuid.UUID) -> None:
    """Dev/bench only: drop the sale's reservations, restore full stock and make it LIVE.

    Run it only when no buyers are active. It does not move `starts_at`/`ends_at`."""
    async with session.begin():
        sale = await session.scalar(select(Sale).where(Sale.id == sale_id).with_for_update())
        if sale is None:
            raise sale_not_found(sale_id)
        await session.execute(delete(Reservation).where(Reservation.sale_id == sale_id))
        await session.execute(
            update(Inventory)
            .where(Inventory.sale_id == sale_id)
            .values(available=sale.total_units, held=0, sold=0, version=0)
        )
        sale.status = SaleStatus.LIVE
