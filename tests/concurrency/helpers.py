"""Shared by the concurrency tests. Every buyer has its own session and connection."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.errors import AppError
from app.db.models import Sale
from app.services.invariants import CheckStatus, InvariantReport, check_sale
from app.services.reservations import create_reservation
from app.strategies.base import InventoryStrategy, ReserveCommand

Sessions = async_sessionmaker[AsyncSession]


async def attempt(
    sessions: Sessions,
    strategy: InventoryStrategy,
    sale_id: uuid.UUID,
    customer_id: str,
    quantity: int = 1,
) -> str:
    """Reserve through the service; return "RESERVED" or the error code."""
    async with sessions() as session:
        try:
            await create_reservation(
                session, strategy, sale_id=sale_id, customer_id=customer_id, quantity=quantity
            )
        except AppError as exc:
            return exc.code
        return "RESERVED"


async def report_for(sessions: Sessions, sale_id: uuid.UUID) -> InvariantReport:
    async with sessions() as session:
        report = await check_sale(session, sale_id)
    assert report is not None
    return report


def statuses(report: InvariantReport) -> dict[str, CheckStatus]:
    return {check.id: check.status for check in report.checks}


async def command_for(
    sessions: Sessions, sale_id: uuid.UUID, customer_id: str, quantity: int = 1
) -> ReserveCommand:
    """For tests that call the strategy directly, to control when the transaction ends."""
    async with sessions() as session:
        sale = (await session.execute(select(Sale).where(Sale.id == sale_id))).scalar_one()
    return ReserveCommand(
        sale_id=sale_id,
        tenant_id=sale.tenant_id,
        customer_id=customer_id,
        quantity=quantity,
        reservation_id=uuid.uuid4(),
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
        per_customer_limit=sale.per_customer_limit,
    )


async def wait_until_blocked(sessions: Sessions, buyers: int = 1) -> None:
    """Return once `buyers` connections to the test database are waiting for a lock."""
    async with asyncio.timeout(5), sessions() as session:
        while (
            await session.scalar(
                text(
                    "SELECT count(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND wait_event_type = 'Lock'"
                )
            )
            or 0
        ) < buyers:
            await session.rollback()  # pg_stat_activity is cached inside a transaction
            await asyncio.sleep(0.01)
