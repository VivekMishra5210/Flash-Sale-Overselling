"""Create a merchant and print its API key once; only the key's hash is stored.

uv run python -m scripts.create_tenant "Shoe Shop" [--rate-limit 50]
"""

import argparse
import asyncio
import secrets
import sys
import uuid

from sqlalchemy import insert

from app.config import get_settings
from app.core.security import hash_api_key
from app.db.models import Tenant
from app.db.session import create_engine, create_sessionmaker


async def create_tenant(database_url: str, name: str, rate_limit: int) -> tuple[uuid.UUID, str]:
    tenant_id, api_key = uuid.uuid4(), f"fg_{secrets.token_urlsafe(32)}"
    engine = create_engine(database_url, pool_size=1)
    try:
        async with create_sessionmaker(engine)() as session, session.begin():
            await session.execute(
                insert(Tenant).values(
                    id=tenant_id,
                    name=name,
                    api_key_hash=hash_api_key(api_key),
                    rate_limit_per_sec=rate_limit,
                )
            )
    finally:
        await engine.dispose()
    return tenant_id, api_key


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Create a merchant.")
    parser.add_argument("name")
    parser.add_argument("--rate-limit", type=int, default=50, help="merchant API calls per second")
    args = parser.parse_args()
    if not args.name or args.rate_limit < 1:
        parser.error("the name must not be empty and the limit must be at least 1")
    new_id, key = asyncio.run(
        create_tenant(get_settings().database_url, args.name, args.rate_limit)
    )
    sys.stdout.write(f"merchant {new_id}\napi key  {key}  (shown once; only its hash is stored)\n")
