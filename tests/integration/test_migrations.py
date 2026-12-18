"""Sync tests: Alembic's env.py calls asyncio.run() itself."""

from alembic import command

from tests.conftest import alembic_config, database_url_with_suffix, recreate_database


def test_upgrade_matches_models_and_downgrade_is_reversible() -> None:
    url = database_url_with_suffix("_test_migrations")
    recreate_database(url)
    config = alembic_config(url)
    command.upgrade(config, "head")
    command.check(config)  # raises if the models and the migrated schema differ
    command.downgrade(config, "base")
    command.upgrade(config, "head")
