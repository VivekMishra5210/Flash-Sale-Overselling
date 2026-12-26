from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db.models import Tenant
from scripts.create_tenant import create_tenant


async def test_a_new_merchant_can_use_its_key(
    client: AsyncClient, settings: Settings, sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id, key = await create_tenant(settings.database_url, "Shoe Shop", 7)

    body = {"sku": "s", "name": "n", "price_paise": 100}
    answer = await client.post("/v1/products", json=body, headers={"X-API-Key": key})
    assert answer.status_code == 201
    async with sessionmaker() as session:
        tenant = (await session.scalars(select(Tenant).where(Tenant.id == tenant_id))).one()
    assert tenant.rate_limit_per_sec == 7
    assert key not in (tenant.api_key_hash, tenant.name)
