"""Sync tests: Alembic's env.py calls asyncio.run() itself."""

import asyncio

from alembic import command
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from tests.conftest import alembic_config, database_url_with_suffix, recreate_database


def run_sql(url: str, *statements: str) -> list[tuple[object, ...]]:
    """Run the statements in one transaction; return the rows of the last one."""

    async def run() -> list[tuple[object, ...]]:
        engine = create_async_engine(url)
        async with engine.begin() as conn:
            for statement in statements:
                result = await conn.execute(text(statement))
            rows = [tuple(row) for row in result] if result.returns_rows else []
        await engine.dispose()
        return rows

    return asyncio.run(run())


def test_upgrade_matches_models_and_downgrade_is_reversible() -> None:
    url = database_url_with_suffix("_test_migrations")
    recreate_database(url)
    config = alembic_config(url)
    command.upgrade(config, "head")
    command.check(config)  # raises if the models and the migrated schema differ
    command.downgrade(config, "base")
    command.upgrade(config, "head")


def test_existing_sales_get_their_counters_as_opening_balance() -> None:
    url = database_url_with_suffix("_test_migrations")
    recreate_database(url)
    config = alembic_config(url)
    command.upgrade(config, "26a3e591e05e")  # before the ledger
    run_sql(
        url,
        "INSERT INTO tenants (id, name, api_key_hash, rate_limit_per_sec) "
        "VALUES (gen_random_uuid(), 't', 'h', 1)",
        "INSERT INTO products (id, tenant_id, sku, name, price_paise) "
        "SELECT gen_random_uuid(), id, 's', 'p', 1 FROM tenants",
        "INSERT INTO sales (id, tenant_id, product_id, total_units, per_customer_limit, "
        "starts_at, ends_at) SELECT gen_random_uuid(), tenant_id, id, 10, 1, now(), "
        "now() + interval '1 day' FROM products",
        "INSERT INTO inventory (sale_id, tenant_id, available, held, sold) "
        "SELECT id, tenant_id, 5, 3, 2 FROM sales",
    )
    command.upgrade(config, "head")
    rows = run_sql(
        url,
        "SELECT event_type, reservation_id, delta_available, delta_held, delta_sold "
        "FROM inventory_ledger",
    )
    assert rows == [("ADJUSTED", None, 5, 3, 2)]


def test_the_ledger_takes_each_event_of_a_reservation_once() -> None:
    """What makes a stream event that is read twice harmless (ADR-0002)."""
    url = database_url_with_suffix("_test_migrations")
    recreate_database(url)
    command.upgrade(alembic_config(url), "head")
    index = run_sql(
        url,
        "SELECT indexdef FROM pg_indexes "
        "WHERE indexname = 'uq_inventory_ledger_reservation_id_event_type'",
    )
    assert len(index) == 1
    assert "UNIQUE" in str(index[0][0])
