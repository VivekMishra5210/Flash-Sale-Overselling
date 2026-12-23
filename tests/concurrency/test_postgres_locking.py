"""What idempotency assumes about PostgreSQL, tested on a bare table without any of our code
(ADR-0003). If one of these fails after a Postgres upgrade, the design is wrong, not the service.

READ COMMITTED (the default) is assumed throughout.
"""

import asyncio
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from tests.concurrency.helpers import Sessions, wait_until_blocked

INSERT = text(
    "INSERT INTO probe (key, body) VALUES ('k', :body) ON CONFLICT DO NOTHING RETURNING body"
)
READ = text("SELECT body FROM probe WHERE key = 'k'")
TAKE_OVER = text(
    "UPDATE probe SET locked_until = now() + interval '30 seconds' "
    "WHERE key = 'k' AND locked_until <= now() RETURNING key"
)


@pytest.fixture(autouse=True)
async def probe_table(sessionmaker: Sessions) -> AsyncIterator[None]:
    async with sessionmaker() as session, session.begin():
        await session.execute(
            text("CREATE TABLE probe (key text PRIMARY KEY, body text, locked_until timestamptz)")
        )
    yield
    async with sessionmaker() as session, session.begin():
        await session.execute(text("DROP TABLE probe"))


async def insert_then_read(session: AsyncSession) -> tuple[str | None, str | None]:
    """In one transaction, like a duplicate request: (what was inserted, what is there after)."""
    async with session.begin():
        inserted = await session.scalar(INSERT, {"body": "duplicate"})
        return inserted, await session.scalar(READ)


async def test_duplicate_insert_waits_then_reads_what_the_winner_committed(
    sessionmaker: Sessions,
) -> None:
    async with sessionmaker() as winner, sessionmaker() as duplicate:
        async with winner.begin():
            await winner.execute(INSERT, {"body": "placeholder"})
            waiting = asyncio.create_task(insert_then_read(duplicate))
            await wait_until_blocked(sessionmaker)
            await winner.execute(text("UPDATE probe SET body = 'final'"))
        # No error that would abort the transaction, and never the placeholder.
        assert await waiting == (None, "final")


async def test_duplicate_insert_takes_the_key_if_the_winner_rolls_back(
    sessionmaker: Sessions,
) -> None:
    async with sessionmaker() as winner, sessionmaker() as duplicate:
        await winner.execute(INSERT, {"body": "winner"})
        waiting = asyncio.create_task(insert_then_read(duplicate))
        await wait_until_blocked(sessionmaker)
        await winner.rollback()
        assert await waiting == ("duplicate", "duplicate")


async def test_only_one_of_many_waiting_duplicates_takes_a_rolled_back_key(
    sessionmaker: Sessions,
) -> None:
    async def duplicate() -> tuple[str | None, str | None]:
        async with sessionmaker() as session:
            return await insert_then_read(session)

    async with sessionmaker() as winner:
        await winner.execute(INSERT, {"body": "winner"})
        waiting = [asyncio.create_task(duplicate()) for _ in range(5)]
        await wait_until_blocked(sessionmaker, buyers=5)
        await winner.rollback()
        results = await asyncio.gather(*waiting)
    assert sorted(results, key=str) == [("duplicate", "duplicate")] + [(None, "duplicate")] * 4


async def test_insert_can_conflict_with_a_row_that_is_gone_when_read(
    sessionmaker: Sessions,
) -> None:
    """The conflict and the read are two statements; a delete can commit in between."""
    async with sessionmaker() as session, session.begin():
        await session.execute(INSERT, {"body": "old"})
    async with sessionmaker() as duplicate, duplicate.begin():
        assert await duplicate.scalar(INSERT, {"body": "duplicate"}) is None
        async with sessionmaker() as cleanup, cleanup.begin():
            await cleanup.execute(text("DELETE FROM probe"))
        assert await duplicate.scalar(READ) is None


async def test_expired_lease_is_taken_over_once(sessionmaker: Sessions) -> None:
    async def take_over(session: AsyncSession) -> str | None:
        async with session.begin():
            taken: str | None = await session.scalar(TAKE_OVER)
            return taken

    async with sessionmaker() as session, session.begin():
        await session.execute(
            text("INSERT INTO probe VALUES ('k', NULL, now() - interval '1 second')")
        )
    async with sessionmaker() as first, sessionmaker() as second:
        async with first.begin():
            assert await first.scalar(TAKE_OVER) == "k"
            waiting = asyncio.create_task(take_over(second))
            await wait_until_blocked(sessionmaker)
        # After the wait Postgres checks the WHERE clause again, against the renewed lease.
        assert await waiting is None
