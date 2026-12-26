"""A process that freezes in the middle of a transaction must not keep its locks."""

import time

import pytest
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db.models import Inventory
from app.db.session import create_engine, create_sessionmaker
from tests.conftest import SaleFactory


async def test_postgres_ends_a_transaction_that_does_not_go_on(
    settings: Settings,
    sessionmaker: async_sessionmaker[AsyncSession],
    make_sale: SaleFactory,
) -> None:
    sale_id = await make_sale()
    locked = select(Inventory).where(Inventory.sale_id == sale_id).with_for_update()
    engine = create_engine(settings.database_url, pool_size=1, idle_in_transaction_s=0.5)
    try:
        async with create_sessionmaker(engine, every_merchant=True)() as frozen:
            await frozen.execute(locked)
            began = time.monotonic()
            async with sessionmaker() as other, other.begin():
                await other.execute(locked)
            assert 0.3 < time.monotonic() - began < 5
            with pytest.raises(DBAPIError):  # and its own work is not saved
                await frozen.execute(select(Inventory.sale_id))
    finally:
        await engine.dispose()
