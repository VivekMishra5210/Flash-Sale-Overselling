"""Create the demo tenant, product and a LIVE 100-unit sale.

Safe to re-run: existing rows and stock are kept (use the admin reset or `make burst` to restore
stock); only the sale's time window is refreshed. IDs are fixed so other tools can find them.

With INVENTORY_STRATEGY=redis_lua, reset the sale once: that puts its stock into Redis. Until then
the API answers 503 STOCK_UNAVAILABLE.

    uv run python -m scripts.seed [--rotate-key]

The API key is stored only as a hash and printed once. If it is lost, --rotate-key replaces it.
"""

import argparse
import asyncio
import secrets
import sys
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert

from app.config import get_settings
from app.core.security import hash_api_key
from app.db.models import Product, Sale, SaleStatus, Tenant
from app.db.session import create_engine, create_sessionmaker
from app.services.ledger import create_inventory

DEMO_TENANT_ID = uuid.UUID("6f0f4c1e-2f6b-4d0a-9c53-0d7c1b1f0a01")
DEMO_PRODUCT_ID = uuid.UUID("a3b1c9d2-7e45-4f18-8b6a-5c2d9e7f0b02")
DEMO_SALE_ID = uuid.UUID("c4d2e8f3-1a56-4b29-9d7c-8e3f0a1b2c03")
DEMO_UNITS = 100


async def seed(rotate_key: bool) -> None:
    api_key = f"fg_{secrets.token_urlsafe(32)}"
    now = datetime.now(UTC)
    window = {"starts_at": now - timedelta(minutes=1), "ends_at": now + timedelta(days=365)}

    engine = create_engine(get_settings().database_url, pool_size=1)
    try:
        async with create_sessionmaker(engine, every_merchant=True)() as session, session.begin():
            new_tenant = await session.scalar(
                insert(Tenant)
                .values(
                    id=DEMO_TENANT_ID,
                    name="Demo Store",
                    api_key_hash=hash_api_key(api_key),
                    rate_limit_per_sec=1000,
                )
                .on_conflict_do_nothing(index_elements=[Tenant.id])
                .returning(Tenant.id)
            )
            if new_tenant is None and rotate_key:
                await session.execute(
                    update(Tenant)
                    .where(Tenant.id == DEMO_TENANT_ID)
                    .values(api_key_hash=hash_api_key(api_key))
                )
            await session.execute(
                insert(Product)
                .values(
                    id=DEMO_PRODUCT_ID,
                    tenant_id=DEMO_TENANT_ID,
                    sku="DEMO-001",
                    name="Limited Sneaker",
                    price_paise=499_900,
                )
                .on_conflict_do_nothing(index_elements=[Product.id])
            )
            await session.execute(
                insert(Sale)
                .values(
                    id=DEMO_SALE_ID,
                    tenant_id=DEMO_TENANT_ID,
                    product_id=DEMO_PRODUCT_ID,
                    total_units=DEMO_UNITS,
                    per_customer_limit=1,
                    status=SaleStatus.LIVE,
                    **window,
                )
                .on_conflict_do_update(index_elements=[Sale.id], set_=window)
            )
            await create_inventory(
                session, sale_id=DEMO_SALE_ID, tenant_id=DEMO_TENANT_ID, units=DEMO_UNITS
            )
    finally:
        await engine.dispose()

    sys.stdout.write(f"sale     {DEMO_SALE_ID} ({DEMO_UNITS} units, LIVE)\n")
    if new_tenant is not None or rotate_key:
        sys.stdout.write(f"api key  {api_key}  (shown once; only its hash is stored)\n")
    else:
        sys.stdout.write(
            "tenant already existed; API key unchanged (--rotate-key makes a new one)\n"
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create the demo tenant, product and sale.")
    parser.add_argument("--rotate-key", action="store_true", help="replace the demo API key")
    asyncio.run(seed(parser.parse_args().rotate_key))
