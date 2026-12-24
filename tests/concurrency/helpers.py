"""Shared by the concurrency tests. Every buyer has its own session and connection."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.errors import AppError
from app.db.models import InventoryLedger, LedgerEvent, Reservation, Sale
from app.services.invariants import CheckStatus, InvariantReport, check_sale
from app.services.reservations import create_reservation, release_reservation
from app.strategies.base import InventoryStrategy, ReserveCommand

Sessions = async_sessionmaker[AsyncSession]


async def attempt(
    sessions: Sessions,
    strategy: InventoryStrategy,
    sale_id: uuid.UUID,
    customer_id: str,
    quantity: int = 1,
    key: str | None = None,
) -> str:
    """Reserve through the service, with a new idempotency key unless one is given; return
    "RESERVED" or the error code."""
    async with sessions() as session:
        try:
            await create_reservation(
                session,
                strategy,
                sale_id=sale_id,
                customer_id=customer_id,
                quantity=quantity,
                idempotency_key=key or str(uuid.uuid4()),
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
        stock_epoch=sale.stock_epoch,
    )


async def wait_until_blocked(sessions: Sessions, buyers: int = 1, timeout_s: float = 5) -> None:
    """Return once `buyers` connections to the test database are waiting for a lock."""
    async with asyncio.timeout(timeout_s), sessions() as session:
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


async def hold(
    sessions: Sessions, strategy: InventoryStrategy, sale_id: uuid.UUID, customer_id: str
) -> uuid.UUID:
    """Reserve one unit through the service and return the reservation id."""
    async with sessions() as session:
        created = await create_reservation(
            session,
            strategy,
            sale_id=sale_id,
            customer_id=customer_id,
            quantity=1,
            idempotency_key=str(uuid.uuid4()),
        )
    return created.reservation.id


async def release(
    sessions: Sessions, strategy: InventoryStrategy, reservation_id: uuid.UUID, customer_id: str
) -> None:
    async with sessions() as session:
        await release_reservation(
            session, strategy, reservation_id=reservation_id, customer_id=customer_id
        )


async def make_overdue(sessions: Sessions, *, sale_id: uuid.UUID) -> None:
    """Move the sale's hold deadlines into the past, so tests need not wait for them."""
    async with sessions() as session, session.begin():
        await session.execute(
            update(Reservation)
            .where(Reservation.sale_id == sale_id)
            .values(expires_at=func.now() - timedelta(minutes=1))
        )


async def expire(
    sessions: Sessions, strategy: InventoryStrategy, sale_id: uuid.UUID, limit: int = 100
) -> int:
    async with sessions() as session, session.begin():
        return await strategy.expire_due(session, sale_id, limit)


async def returns_per_hold(sessions: Sessions, sale_id: uuid.UUID) -> dict[uuid.UUID, int]:
    """How many times each hold's stock was given back, according to the ledger."""
    async with sessions() as session:
        rows = await session.execute(
            select(InventoryLedger.reservation_id, func.count())
            .where(
                InventoryLedger.sale_id == sale_id,
                InventoryLedger.event_type.in_([LedgerEvent.RELEASED, LedgerEvent.EXPIRED]),
            )
            .group_by(InventoryLedger.reservation_id)
        )
        return {reservation_id: count for reservation_id, count in rows if reservation_id}


async def sale_status(sessions: Sessions, sale_id: uuid.UUID) -> str:
    async with sessions() as session:
        return (await session.execute(select(Sale.status).where(Sale.id == sale_id))).scalar_one()
