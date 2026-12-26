"""New sales, written directly to the database of the stack that benchmark/ starts for itself."""

import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import Product, Sale, Tenant
from app.services.ledger import create_inventory


async def insert_sale(
    sessions: async_sessionmaker[AsyncSession],
    *,
    units: int,
    hold_ttl_s: int = 300,
    admit_rate: int | None = None,  # not None: with a waiting room
    starts_in_s: float = -60,
) -> uuid.UUID:
    """LIVE, with its own merchant. With `redis_lua` it has no stock until it is reset once."""
    sale_id, tenant_id, product_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    now = datetime.now(UTC)
    async with sessions() as session, session.begin():
        await session.execute(
            insert(Tenant).values(
                id=tenant_id, name="Bench", api_key_hash=tenant_id.hex, rate_limit_per_sec=1000
            )
        )
        await session.execute(
            insert(Product).values(
                id=product_id, tenant_id=tenant_id, sku="B", name="Bench", price_paise=1000
            )
        )
        await session.execute(
            insert(Sale).values(
                id=sale_id,
                tenant_id=tenant_id,
                product_id=product_id,
                total_units=units,
                per_customer_limit=1,
                hold_ttl_seconds=hold_ttl_s,
                waiting_room_enabled=admit_rate is not None,
                admit_rate_per_sec=admit_rate,
                status="LIVE",
                starts_at=now + timedelta(seconds=starts_in_s),
                ends_at=now + timedelta(hours=6),
            )
        )
        await create_inventory(session, sale_id=sale_id, tenant_id=tenant_id, units=units)
    return sale_id
