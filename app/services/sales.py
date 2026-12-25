"""Sales: creation, reading, lifecycle transitions and the admin reset.

Every time comparison uses Postgres's `now()`, so containers with different clocks cannot disagree
about whether a sale has started or ended.
"""

import uuid
from collections.abc import Sequence
from datetime import timedelta

from sqlalchemy import ColumnElement, CursorResult, delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError, sale_not_found
from app.db.models import (
    IdempotencyKey,
    Inventory,
    InventoryLedger,
    Order,
    OutboxEvent,
    Payment,
    Product,
    Reservation,
    ReservationStatus,
    Sale,
    SaleStatus,
    StreamPosition,
    hold_is_live,
    hold_is_overdue,
)
from app.schemas.sales import ReservationCounts, SaleCreate, SaleStats
from app.services.ledger import add_opening_balance, create_inventory
from app.services.products import product_not_found
from app.services.stream import lock_persister
from app.services.waiting_room import WaitingRoom
from app.strategies.base import InventoryStrategy

MIN_LEAD_TIME = timedelta(seconds=10)
WARM_UP_TIME = timedelta(seconds=60)


async def create_sale(
    session: AsyncSession,
    strategy: InventoryStrategy,
    waiting_room: WaitingRoom,
    tenant_id: uuid.UUID,
    data: SaleCreate,
) -> Sale:
    if data.waiting_room_enabled and not waiting_room.available:
        # Accepting it would promise a queue that nobody can join.
        raise AppError(
            code="WAITING_ROOM_UNAVAILABLE",
            status=422,
            title="Waiting room not available",
            detail="This server runs without waiting rooms; send waiting_room_enabled: false.",
        )
    async with session.begin():
        # The sale and its stock are created together: a sale without stock cannot exist.
        now = await session.scalar(
            select(func.now()).where(
                select(Product.id)
                .where(Product.id == data.product_id, Product.tenant_id == tenant_id)
                .exists()
            )
        )
        if now is None:
            raise product_not_found(data.product_id)
        if data.starts_at < now + MIN_LEAD_TIME:
            raise AppError(
                code="SALE_STARTS_TOO_SOON",
                status=422,
                title="Sale starts too soon",
                detail="starts_at must be at least 10 seconds in the future.",
            )
        warm_now = data.starts_at < now + WARM_UP_TIME
        sale = Sale(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            status=SaleStatus.WARMING if warm_now else SaleStatus.SCHEDULED,
            **data.model_dump(),
        )
        session.add(sale)
        await session.flush()
        await create_inventory(
            session, sale_id=sale.id, tenant_id=tenant_id, units=sale.total_units
        )
        if warm_now:
            await strategy.warm(session, sale.id)
    if sale.waiting_room_enabled:
        await waiting_room.open(sale.id, sale.ends_at)
    return sale


async def get_sale(session: AsyncSession, tenant_id: uuid.UUID, sale_id: uuid.UUID) -> Sale:
    async with session.begin():
        sale = await session.scalar(
            select(Sale).where(Sale.id == sale_id, Sale.tenant_id == tenant_id)
        )
    if sale is None:
        raise sale_not_found(sale_id)
    return sale


async def get_stats(session: AsyncSession, tenant_id: uuid.UUID, sale_id: uuid.UUID) -> SaleStats:
    has_status = Reservation.status
    counts = (
        select(
            func.count().filter(hold_is_live()).label("held"),
            func.count().filter(has_status == ReservationStatus.CONFIRMED).label("confirmed"),
            func.count().filter(has_status == ReservationStatus.RELEASED).label("released"),
            func.count()
            .filter((has_status == ReservationStatus.EXPIRED) | hold_is_overdue())
            .label("expired"),
        )
        .where(Reservation.sale_id == sale_id)
        .subquery()
    )
    # One statement = one snapshot, as in services/invariants.py.
    statement = (
        select(
            Sale.status,
            Sale.total_units,
            Inventory.available,
            Inventory.held,
            Inventory.sold,
            counts.c.held.label("holds"),
            counts.c.confirmed,
            counts.c.released,
            counts.c.expired,
        )
        .join(Inventory, Inventory.sale_id == Sale.id)
        .join(counts, Sale.id == sale_id)
        .where(Sale.id == sale_id, Sale.tenant_id == tenant_id)
    )
    async with session.begin():
        row = (await session.execute(statement)).one_or_none()
    if row is None:
        raise sale_not_found(sale_id)
    return SaleStats(
        sale_id=sale_id,
        status=SaleStatus(row.status),
        total_units=row.total_units,
        available=row.available,
        held=row.held,
        sold=row.sold,
        reservations=ReservationCounts(
            held=row.holds, confirmed=row.confirmed, released=row.released, expired=row.expired
        ),
    )


# Lifecycle, driven by workers/sale_scheduler.py. Every transition names the status it starts from,
# so any number of schedulers can run. They lock only sales rows: expiring holds in the same
# transaction would lock sale -> reservation, against the lock order (ADR-0005).


async def sales_to_warm(session: AsyncSession) -> list[uuid.UUID]:
    async with session.begin():
        return list(await session.scalars(select(Sale.id).where(_due_to_warm())))


async def warm_sale(session: AsyncSession, strategy: InventoryStrategy, sale_id: uuid.UUID) -> bool:
    """SCHEDULED -> WARMING. If warming fails or the worker dies, the sale stays SCHEDULED and the
    next tick tries again."""
    async with session.begin():
        sale = await session.scalar(
            select(Sale)
            .where(Sale.id == sale_id, _due_to_warm())
            .with_for_update(skip_locked=True, key_share=True)
        )
        if sale is None:
            return False  # another scheduler has it
        await create_inventory(
            session, sale_id=sale.id, tenant_id=sale.tenant_id, units=sale.total_units
        )
        await strategy.warm(session, sale.id)
        sale.status = SaleStatus.WARMING
    return True


async def start_due_sales(session: AsyncSession) -> int:
    """WARMING -> LIVE."""
    return await _transition(
        session,
        [SaleStatus.WARMING],
        SaleStatus.LIVE,
        (Sale.starts_at <= func.now()) & (Sale.ends_at > func.now()),
    )


async def end_due_sales(session: AsyncSession) -> int:
    """Anything -> ENDED. Holds need no extra step: none is valid past `ends_at`."""
    not_ended = [status for status in SaleStatus if status is not SaleStatus.ENDED]
    return await _transition(session, not_ended, SaleStatus.ENDED, Sale.ends_at <= func.now())


def _due_to_warm() -> ColumnElement[bool]:
    return (
        (Sale.status == SaleStatus.SCHEDULED)
        & (Sale.starts_at <= func.now() + WARM_UP_TIME)
        & (Sale.ends_at > func.now())
    )


async def _transition(
    session: AsyncSession, expected: Sequence[SaleStatus], new: SaleStatus, due: ColumnElement[bool]
) -> int:
    # SKIP LOCKED: two schedulers updating the same sales in a different order could deadlock.
    claimed = (
        select(Sale.id)
        .where(Sale.status.in_(expected), due)
        .with_for_update(skip_locked=True, key_share=True)
        .cte("claimed")
    )
    async with session.begin():
        result = await session.execute(
            update(Sale)
            .where(Sale.id.in_(select(claimed.c.id)), Sale.status.in_(expected))
            .values(status=new)
            .execution_options(synchronize_session=False)
        )
    assert isinstance(result, CursorResult)
    return result.rowcount


async def reset_sale(
    session: AsyncSession,
    strategy: InventoryStrategy,
    sale_id: uuid.UUID,
    waiting_room: WaitingRoom | None = None,
) -> None:
    """Dev/bench only: drop the sale's orders, payments, reservations, ledger and idempotency
    keys, restore full stock with a new opening balance, and make it LIVE. The only code that
    deletes ledger rows.

    The running strategy gets the stock, whichever had it before. With `redis_lua` that is a new
    epoch, so events and holds from before the reset no longer count (ADR-0002).

    Run it only when no buyers are active. It does not move `starts_at`/`ends_at`."""
    async with session.begin():
        # First, as in the persister itself. It must not write while the rows are replaced.
        await lock_persister(session)
        sale = await session.scalar(select(Sale).where(Sale.id == sale_id))
        if sale is None:
            raise sale_not_found(sale_id)
        old_epoch = sale.stock_epoch
        # Otherwise a repeated request would replay a reservation that no longer exists.
        await session.execute(delete(IdempotencyKey).where(IdempotencyKey.sale_id == sale_id))
        order_ids = select(Order.id).where(Order.sale_id == sale_id)
        await session.execute(order_ids.with_for_update())
        await session.execute(delete(OutboxEvent).where(OutboxEvent.aggregate_id.in_(order_ids)))
        await session.execute(delete(Payment).where(Payment.order_id.in_(order_ids)))
        await session.execute(delete(Order).where(Order.sale_id == sale_id))
        # Workers may be running, so lock in the usual order. Locking the reservations first also
        # means no worker can add a ledger row for them after the ledger has been cleared.
        await session.execute(
            select(Reservation.id).where(Reservation.sale_id == sale_id).with_for_update()
        )
        await session.execute(delete(InventoryLedger).where(InventoryLedger.sale_id == sale_id))
        await session.execute(delete(StreamPosition).where(StreamPosition.sale_id == sale_id))
        await session.execute(delete(Reservation).where(Reservation.sale_id == sale_id))
        await session.execute(
            update(Inventory)
            .where(Inventory.sale_id == sale_id)
            .values(available=sale.total_units, held=0, sold=0, version=0)
        )
        await add_opening_balance(
            session, sale_id=sale_id, tenant_id=sale.tenant_id, units=sale.total_units
        )
        sale.status = SaleStatus.LIVE
        sale.stock_epoch = None
        sale.stock_paused_at = None
        await session.flush()
        await strategy.warm(session, sale_id)
    if old_epoch is not None:
        await strategy.forget(old_epoch)
    if waiting_room is not None and sale.waiting_room_enabled:
        await waiting_room.open(sale_id, sale.ends_at, empty_it=True)
