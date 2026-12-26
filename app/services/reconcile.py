"""Repairing what `drift.py` finds (ADR-0006).

Stock in Redis is never corrected in place. The sale is paused, looked at again, and if the drift is
real, Postgres works out what every buyer was promised and a new stock is made from that, under a
new epoch. The old one can then do no harm, whatever still happens to it.

    pause -> look again -> rebuild in Postgres (one transaction) -> restore in Redis -> resume

One reconciler works on a sale at a time. If it dies, the sale stays paused, which is safe, and the
next round continues from whatever it finds. Three things keep a reconciler that was replaced
without noticing from doing damage: its connection held the lock, so without the lock it cannot
write to Postgres; every write names the pause and the epoch it belongs to; and restore.lua does not
touch a stock that is newer than its own.

What must never happen is that a sold unit is offered again. So `available` is never adjusted: it is
the total minus everything that anybody, Redis included, says is held or sold.
"""

import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import StrEnum

import structlog
from redis.exceptions import RedisError
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from app.db.models import (
    DriftAction,
    DriftKind,
    Inventory,
    InventoryLedger,
    LedgerEvent,
    Order,
    OrderStatus,
    Reservation,
    ReservationStatus,
    Sale,
    SaleStatus,
    StreamPosition,
)
from app.db.redis import UnsafeRedisSettings
from app.db.session import every_merchant_session
from app.services.drift import (
    Drift,
    Promise,
    as_dict,
    compare_counters,
    compare_reservations,
    read_postgres_stock,
    read_promises,
    report,
)
from app.services.orders import late_reservation_id
from app.services.payments.base import PaymentProvider
from app.services.payments.polling import ask
from app.services.stream import MOVES, lock_persister
from app.strategies.base import InventoryStrategy
from app.strategies.queries import change_sale_status, upsert_reservations
from app.strategies.redis_lua import RedisLuaStrategy, row_for
from app.strategies.redis_stock import Counters, Hold, HoldStatus, SaleStock

logger = structlog.stdlib.get_logger(__name__)

# First half of the advisory lock; the sale is the second. PERSISTER_LOCK is a one-part lock, and
# Postgres keeps the two kinds apart.
RECONCILER_LOCK = 0x5245434F  # "RECO"
PROVIDER_ANSWERS_WITHIN_S = 10  # all questions of one rebuild together
ROWS_PER_INSERT = 1000  # a statement takes at most 32,767 parameters


class Outcome(StrEnum):
    OK = "OK"
    REPAIRED = "REPAIRED"
    REPORTED = "REPORTED"  # needs a person, or is not ours to repair
    DISMISSED = "DISMISSED"  # the second look found nothing
    RESUMED = "RESUMED"  # paused by a reconciler that died; nothing was left to repair
    UNFINISHED = "UNFINISHED"  # Redis lost data again meanwhile; stays paused, try again
    SKIPPED = "SKIPPED"  # the running strategy does not own this sale's stock
    BUSY = "BUSY"  # another reconciler has it
    UNAVAILABLE = "UNAVAILABLE"  # Redis does not answer; try again


# --- One at a time ---


@asynccontextmanager
async def only_reconciler(
    engine: AsyncEngine, sale_id: uuid.UUID
) -> AsyncIterator[AsyncSession | None]:
    """A session on a connection that holds the sale's lock across several transactions, or None if
    another reconciler has it. Lock and writes share the connection: losing one loses both."""
    key = (RECONCILER_LOCK, func.hashtext(str(sale_id)))
    async with (
        engine.connect() as connection,
        every_merchant_session(connection) as session,
    ):
        async with session.begin():
            locked = await session.scalar(select(func.pg_try_advisory_lock(*key)))
        if not locked:
            yield None
            return
        try:
            yield session
        finally:
            try:
                await session.rollback()
                async with session.begin():
                    await session.execute(select(func.pg_advisory_unlock(*key)))
            except BaseException:
                # Back in the pool, the connection would keep the lock. Closed, it cannot.
                await connection.invalidate()
                raise


async def pause(
    session: AsyncSession, sale_id: uuid.UUID, stock_epoch: uuid.UUID
) -> datetime | None:
    """From when this returns until `resume`, no reserve, release, checkout or payment of the sale
    commits. Returns the mark that makes the pause ours, or None if the sale has other stock now.

    Pausing again takes over: whoever paused it before can no longer change anything."""
    async with session.begin():
        paused_at: datetime | None = await session.scalar(
            update(Sale)
            .where(Sale.id == sale_id, Sale.stock_epoch == stock_epoch)
            .values(stock_paused_at=func.clock_timestamp())
            .returning(Sale.stock_paused_at)
            .execution_options(synchronize_session=False)
        )
    if paused_at is None:
        return None
    # Newcomers see the mark. Those who looked before it hold FOR KEY SHARE until they commit; this
    # waits for them. Two steps, because newcomers could otherwise keep us waiting for ever.
    async with session.begin():
        await session.execute(select(Sale.id).where(Sale.id == sale_id).with_for_update())
    return paused_at


async def resume(
    session: AsyncSession, sale_id: uuid.UUID, stock_epoch: uuid.UUID, paused_at: datetime
) -> bool:
    """False, changing nothing, if the pause is no longer ours."""
    async with session.begin():
        resumed = await session.scalar(
            update(Sale)
            .where(
                Sale.id == sale_id,
                Sale.stock_epoch == stock_epoch,
                Sale.stock_paused_at == paused_at,
            )
            .values(stock_paused_at=None)
            .returning(func.clock_timestamp())
            .execution_options(synchronize_session=False)
        )
    if resumed is not None:
        seconds = round((resumed - paused_at).total_seconds(), 3)
        logger.info("stock_resumed", sale_id=str(sale_id), paused_s=seconds)
    return resumed is not None


async def sales_to_reconcile(
    session: AsyncSession, strategy: InventoryStrategy, retention: timedelta
) -> Sequence[uuid.UUID]:
    """Inside the caller's transaction: the sales whose stock this strategy owns. For redis_lua from
    the moment the stock is in Redis. Not long after the end: then nothing can change any more, and
    Redis may soon forget the sale."""
    owned = (
        Sale.stock_epoch.is_not(None)
        if strategy.in_redis
        else Sale.stock_epoch.is_(None) & (Sale.status != SaleStatus.SCHEDULED)
    )
    sales = await session.scalars(
        select(Sale.id)
        .where(owned, Sale.ends_at > func.now() - retention)
        # Closed ones first: buyers are waiting.
        .order_by(Sale.stock_paused_at.asc().nulls_last(), Sale.ends_at)
    )
    return sales.all()


async def reconcile_sale(
    engine: AsyncEngine,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    sale_id: uuid.UUID,
    *,
    thorough: bool = False,
) -> Outcome:
    """Find drift and repair what may be repaired. `thorough`: compare every reservation in Redis
    now, however recently that was done."""
    async with every_merchant_session(engine) as session:
        async with session.begin():
            epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == sale_id))
        if isinstance(strategy, RedisLuaStrategy) and epoch is not None:
            return await reconcile_redis_sale(
                engine, strategy, provider, sale_id, thorough=thorough
            )
        if strategy.in_redis or epoch is not None:
            return Outcome.SKIPPED
        return await reconcile_postgres_sale(session, strategy, sale_id)


async def reconcile_now(
    session: AsyncSession,
    engine: AsyncEngine,
    strategy: InventoryStrategy,
    provider: PaymentProvider,
    retention: timedelta,
    sale_id: uuid.UUID | None = None,
) -> list[tuple[uuid.UUID, Outcome]] | None:
    """All sales, or one; None if that one does not exist."""
    async with session.begin():
        if sale_id is None:
            sale_ids = await sales_to_reconcile(session, strategy, retention)
        elif await session.get(Sale, sale_id) is None:
            return None
        else:
            sale_ids = [sale_id]
    return [
        (id_, await reconcile_sale(engine, strategy, provider, id_, thorough=True))
        for id_ in sale_ids
    ]


# --- Stock in Postgres ---


async def reconcile_postgres_sale(
    session: AsyncSession, strategy: InventoryStrategy, sale_id: uuid.UUID
) -> Outcome:
    """The reservations are right, because they are what buyers were promised; the counters follow.
    No pause is needed: every writer changes `inventory`, so its row lock stops them all."""
    async with session.begin():
        stock = await read_postgres_stock(session, sale_id)
    if stock.drift is None and stock.fitting_status is None:
        return Outcome.OK
    async with session.begin():
        if not strategy.loses_updates:
            await session.execute(
                select(Inventory.sale_id).where(Inventory.sale_id == sale_id).with_for_update()
            )
        stock = await read_postgres_stock(session, sale_id)
        drift = stock.drift
        if drift is not None and (strategy.loses_updates or drift.kind is DriftKind.OVERSOLD):
            await report(session, sale_id, drift, DriftAction.REPORTED)
            return Outcome.REPORTED
        if drift is not None:
            await set_counters(session, sale_id, stock.tenant_id, stock.promised)
            await report(session, sale_id, drift, DriftAction.REPAIRED)
    if strategy.loses_updates:
        return Outcome.OK
    status = await _repair_status(session, sale_id)
    return Outcome.REPAIRED if drift is not None else status


async def _repair_status(session: AsyncSession, sale_id: uuid.UUID) -> Outcome:
    async with session.begin():
        if (await read_postgres_stock(session, sale_id)).fitting_status is None:
            return Outcome.OK
    async with session.begin():
        await session.execute(
            select(Inventory.sale_id).where(Inventory.sale_id == sale_id).with_for_update()
        )
        stock = await read_postgres_stock(session, sale_id)
        fits = stock.fitting_status
        if fits is None:
            return Outcome.OK
        await change_sale_status(session, sale_id, SaleStatus(stock.sale_status), fits)
        details = {"status": stock.sale_status, "should_be": fits, **as_dict(stock.counters)}
        await report(session, sale_id, Drift(DriftKind.SALE_STATUS, details), DriftAction.REPAIRED)
    return Outcome.REPAIRED


# --- Stock in Redis ---


async def reconcile_redis_sale(
    engine: AsyncEngine,
    strategy: RedisLuaStrategy,
    provider: PaymentProvider,
    sale_id: uuid.UUID,
    *,
    thorough: bool = False,
) -> Outcome:
    async with only_reconciler(engine, sale_id) as session:
        if session is None:
            return Outcome.BUSY
        try:
            await strategy.check_settings()
            return await _reconcile(session, strategy, provider, sale_id, thorough)
        except (RedisError, UnsafeRedisSettings) as exc:
            # Nothing can be sold without Redis either. If the sale is paused, it stays so.
            logger.error("reconcile_without_redis", sale_id=str(sale_id), error=repr(exc))
            return Outcome.UNAVAILABLE


async def _reconcile(
    session: AsyncSession,
    strategy: RedisLuaStrategy,
    provider: PaymentProvider,
    sale_id: uuid.UUID,
    thorough: bool,
) -> Outcome:
    async with session.begin():
        sale = (
            await session.execute(
                select(Sale.stock_epoch, Sale.stock_paused_at).where(Sale.id == sale_id)
            )
        ).one()
    if sale.stock_epoch is None:
        return Outcome.OK
    first = await _find_drift(session, strategy, sale_id, thorough)
    if first is None and sale.stock_paused_at is None:
        return await _repair_status(session, sale_id)

    epoch: uuid.UUID = sale.stock_epoch
    paused_at = await pause(session, sale_id, epoch)
    if paused_at is None:
        return Outcome.BUSY  # reset a moment ago
    # Only now does everything stand still. What looked wrong before may be right after all.
    drift = await _find_drift(session, strategy, sale_id, thorough=True)
    if drift is not None:
        paid = await _paid_holds(session, strategy, provider, sale_id, epoch)
        rebuilt = await _rebuild(session, strategy, sale_id, epoch, paused_at, drift, paid)
        if isinstance(rebuilt, Outcome):
            return rebuilt
        epoch = rebuilt
        if left := await _find_drift(session, strategy, sale_id, thorough=True):
            # Better paused than wrong. The next round tries again.
            logger.error("drift_after_rebuild", sale_id=str(sale_id), kind=left.kind)
            return Outcome.UNFINISHED
    elif first is not None:
        async with session.begin():
            await report(session, sale_id, first, DriftAction.DISMISSED)
    if not await resume(session, sale_id, epoch, paused_at):
        return Outcome.BUSY
    if drift is not None:
        return Outcome.REPAIRED
    return Outcome.DISMISSED if first is not None else Outcome.RESUMED


async def _find_drift(
    session: AsyncSession, strategy: RedisLuaStrategy, sale_id: uuid.UUID, thorough: bool
) -> Drift | None:
    return await compare_counters(
        session, strategy.stock, strategy.stream, sale_id
    ) or await compare_reservations(session, strategy.stock, sale_id, force=thorough)


@dataclass(frozen=True, slots=True)
class _Plan:
    """What the new stock must contain."""

    holds: list[Hold]
    counters: Counters  # `available` is negative if more was promised than exists


def _plan(
    total_units: int,
    epoch: uuid.UUID,
    sale_id: uuid.UUID,
    promises: Sequence[tuple[Promise, HoldStatus | None]],
    paid: set[uuid.UUID],
    now: datetime,
) -> _Plan:
    """`promises`: with what Redis still knows about each. `paid`: holds whose money the provider
    has. `now`: by the clock of Redis, which also set the deadlines."""
    holds = [
        Hold(
            id=promise.id,
            epoch=epoch,
            sale_id=sale_id,
            tenant_id=promise.tenant_id,
            customer_id=promise.customer_id,
            quantity=promise.quantity,
            expires_at=promise.expires_at,
            status=_how_it_ends(promise, in_redis, now),
        )
        for promise, in_redis in promises
    ]
    left = total_units - sum(hold.quantity for hold in holds if hold.status in _TAKES_UNITS)
    for number, (hold, (promise, in_redis)) in enumerate(zip(holds, promises, strict=True)):
        if hold.id not in paid or promise.fixed_status is not None:
            continue
        if hold.status is HoldStatus.EXPIRED and in_redis is not HoldStatus.EXPIRED:
            # Overdue, and nobody knows whether Redis had sold it in time. In favour of the buyer,
            # unless somebody else has the units: then this is a late payment.
            if hold.quantity > left:
                continue
            left -= hold.quantity
        elif hold.status is not HoldStatus.HELD:
            continue
        holds[number] = replace(hold, status=HoldStatus.SOLD)
    held, sold = (
        sum(hold.quantity for hold in holds if hold.status is status) for status in _TAKES_UNITS
    )
    return _Plan(holds, Counters(left, held, sold))


_TAKES_UNITS = (HoldStatus.HELD, HoldStatus.SOLD)


def _how_it_ends(promise: Promise, in_redis: HoldStatus | None, now: datetime) -> HoldStatus:
    if promise.fixed_status is not None:
        # Also if Redis says it is sold and Postgres that it ended: its units may be sold again
        # already. Its payment then counts as late (ADR-0004).
        return promise.fixed_status
    if in_redis is not None and in_redis is not HoldStatus.HELD:
        return in_redis  # Redis is ahead; above all, sold is sold
    return HoldStatus.HELD if promise.expires_at > now else HoldStatus.EXPIRED


async def _paid_holds(
    session: AsyncSession,
    strategy: RedisLuaStrategy,
    provider: PaymentProvider,
    sale_id: uuid.UUID,
    epoch: uuid.UUID,
) -> set[uuid.UUID]:
    """Holds that were paid, as only the provider may still know: Redis sold them, lost that, and
    Postgres never committed it. No transaction is open while we ask, and the sale is paused, so the
    time is limited. What is not answered counts as unpaid; the order is asked about again later."""
    async with session.begin():
        orders = (
            await session.execute(
                select(
                    Order.reservation_id,
                    Order.provider_order_id,
                    Order.amount_paise,
                    Order.currency,
                )
                .join(Reservation, Reservation.id == Order.reservation_id)
                .where(
                    Order.sale_id == sale_id,
                    Order.status.in_([OrderStatus.PENDING_PAYMENT, OrderStatus.FAILED]),
                    Order.provider == provider.name,
                    Order.provider_order_id.is_not(None),
                    Reservation.status == ReservationStatus.HELD,
                )
            )
        ).all()
    known = await strategy.stock.statuses_in(epoch, [order.reservation_id for order in orders])
    unclear = {
        order.provider_order_id: order
        for order, status in zip(orders, known, strict=True)
        if status in (None, HoldStatus.HELD)
    }
    answers = await ask(provider, list(unclear), within_s=PROVIDER_ANSWERS_WITHIN_S)
    if silent := sum(answer is None for answer in answers.values()):
        logger.warning("rebuild_without_provider", sale_id=str(sale_id), orders=silent)
    return {
        unclear[id_].reservation_id
        for id_, payments in answers.items()
        for payment in payments or []
        if (payment.amount_paise, payment.currency)
        == (unclear[id_].amount_paise, unclear[id_].currency)
    }


async def _rebuild(
    session: AsyncSession,
    strategy: RedisLuaStrategy,
    sale_id: uuid.UUID,
    old_epoch: uuid.UUID,
    paused_at: datetime,
    drift: Drift,
    paid: set[uuid.UUID],
) -> uuid.UUID | Outcome:
    """Returns the new epoch. The sale stays paused."""
    new_epoch = uuid.uuid4()
    async with session.begin():
        # The persister must not move the counters while we set them. Its events of the old epoch
        # are ignored from the commit on: what they say is in the reservations we read here.
        await lock_persister(session)
        sale = await session.scalar(
            select(Sale).where(
                Sale.id == sale_id,
                Sale.stock_epoch == old_epoch,
                Sale.stock_paused_at == paused_at,
            )
        )
        if sale is None:
            return Outcome.BUSY
        promises = await _promises_with_redis(session, strategy, sale_id, old_epoch)
        plan = _plan(
            sale.total_units, new_epoch, sale_id, promises, paid, await strategy.stock.now()
        )
        if plan.counters.available < 0:
            # Stays paused. Unpaid holds run out, which may make room; otherwise a person decides.
            details = {"units": -plan.counters.available, "promised": as_dict(plan.counters)}
            await report(session, sale_id, Drift(DriftKind.OVERSOLD, details), DriftAction.REPORTED)
            return Outcome.REPORTED
        await _write_plan(session, sale, plan, drift)
        await session.execute(delete(StreamPosition).where(StreamPosition.epoch == old_epoch))
        mine = await session.scalar(
            update(Sale)
            .where(
                Sale.id == sale_id,
                Sale.stock_epoch == old_epoch,
                Sale.stock_paused_at == paused_at,
            )
            .values(stock_epoch=new_epoch)
            .returning(Sale.id)
            .execution_options(synchronize_session=False)
        )
        if mine is None:
            await session.rollback()
            return Outcome.BUSY
        # We hold the sale's row, so a newer stock cannot exist yet: every one that Redis has is
        # old. There may be several, if an earlier rebuild died before it cleaned up.
        outdated = {old_epoch, *await strategy.stock.epochs_of(sale_id)}
        stock = SaleStock(
            sale_id=sale.id,
            tenant_id=sale.tenant_id,
            units=sale.total_units,
            customer_limit=sale.per_customer_limit,
            hold_ttl_seconds=sale.hold_ttl_seconds,
            ends_at=sale.ends_at,
        )
    # The old stock goes first: while it exists, a late script could still move its reservations.
    for epoch in outdated:
        await strategy.stock.delete(epoch)
    if not await strategy.stock.restore(new_epoch, stock, plan.holds, plan.counters):
        return Outcome.BUSY
    logger.warning(
        "stock_rebuilt",
        sale_id=str(sale_id),
        reservations=len(plan.holds),
        **as_dict(plan.counters),
    )
    return new_epoch


async def _promises_with_redis(
    session: AsyncSession, strategy: RedisLuaStrategy, sale_id: uuid.UUID, epoch: uuid.UUID
) -> list[tuple[Promise, HoldStatus | None]]:
    """Reservations that only Redis knows are left out: their buyers never got an answer, and the
    saved key makes their retry a normal new attempt. The exception is the new reservation of a late
    payment, which Redis has sold: its id follows from the order."""
    promises = list(await read_promises(session, sale_id))
    known = {promise.id for promise in promises}
    unpaid = await session.scalars(
        select(Order.id).where(
            Order.sale_id == sale_id,
            Order.status.in_([OrderStatus.PENDING_PAYMENT, OrderStatus.FAILED]),
        )
    )
    late = [id_ for id_ in map(late_reservation_id, unpaid) if id_ not in known]
    for id_, status in zip(late, await strategy.stock.statuses_in(epoch, late), strict=True):
        hold = await strategy.stock.find(id_) if status is HoldStatus.SOLD else None
        if hold is not None:
            promises.append(
                Promise(
                    hold.id,
                    hold.tenant_id,
                    hold.customer_id,
                    hold.quantity,
                    hold.expires_at,
                    "HELD",
                    sold=True,
                    has_row=False,
                )
            )
    found = await strategy.stock.statuses_in(epoch, [promise.id for promise in promises])
    return list(zip(promises, found, strict=True))


async def _write_plan(session: AsyncSession, sale: Sale, plan: _Plan, drift: Drift) -> None:
    """Bring Postgres to the plan. Lock order: reservation -> inventory -> sale."""
    for start in range(0, len(plan.holds), ROWS_PER_INSERT):
        batch = plan.holds[start : start + ROWS_PER_INSERT]
        await upsert_reservations(session, [row_for(hold) for hold in batch])
        # What really happened gets its real ledger row, unless it has it.
        await session.execute(
            insert(InventoryLedger)
            .values([row for hold in batch for row in _ledger_rows(hold)])
            .on_conflict_do_nothing(
                index_elements=[InventoryLedger.reservation_id, InventoryLedger.event_type]
            )
        )
    before = await set_counters(session, sale.id, sale.tenant_id, plan.counters)
    if sale.status in (SaleStatus.LIVE, SaleStatus.SOLD_OUT):
        fits = SaleStatus.LIVE if plan.counters.available else SaleStatus.SOLD_OUT
        await change_sale_status(session, sale.id, SaleStatus(sale.status), fits)
    details = {
        **drift.details,
        "inventory_before": as_dict(before),
        "after": as_dict(plan.counters),
        "reservations": len(plan.holds),
    }
    await report(session, sale.id, replace(drift, details=details), DriftAction.REPAIRED)


def _ledger_rows(hold: Hold) -> list[dict[str, object]]:
    events = [LedgerEvent.RESERVED]
    if hold.status is not HoldStatus.HELD:
        events.append(LedgerEvent(hold.status))
    return [
        {
            "tenant_id": hold.tenant_id,
            "sale_id": hold.sale_id,
            "reservation_id": hold.id,
            "event_type": event,
            "delta_available": MOVES[event][0] * hold.quantity,
            "delta_held": MOVES[event][1] * hold.quantity,
            "delta_sold": MOVES[event][2] * hold.quantity,
        }
        for event in events
    ]


async def set_counters(
    session: AsyncSession, sale_id: uuid.UUID, tenant_id: uuid.UUID, target: Counters
) -> Counters:
    """Set the counters to `target` and make the ledger add up to it (I5) without touching any of
    its rows: what they do not explain becomes one ADJUSTED row. Returns the counters before."""
    before = (
        await session.execute(
            select(Inventory.available, Inventory.held, Inventory.sold)
            .where(Inventory.sale_id == sale_id)
            .with_for_update()
        )
    ).one()
    ledger = (
        await session.execute(
            select(
                *(
                    func.coalesce(func.sum(delta), 0)
                    for delta in (
                        InventoryLedger.delta_available,
                        InventoryLedger.delta_held,
                        InventoryLedger.delta_sold,
                    )
                )
            ).where(InventoryLedger.sale_id == sale_id)
        )
    ).one()
    unexplained = [
        wanted - explained
        for wanted, explained in zip(
            (target.available, target.held, target.sold), ledger, strict=True
        )
    ]
    if any(unexplained):
        await session.execute(
            insert(InventoryLedger).values(
                tenant_id=tenant_id,
                sale_id=sale_id,
                event_type=LedgerEvent.ADJUSTED,
                delta_available=unexplained[0],
                delta_held=unexplained[1],
                delta_sold=unexplained[2],
            )
        )
    await session.execute(
        update(Inventory)
        .where(Inventory.sale_id == sale_id)
        .values(
            available=target.available,
            held=target.held,
            sold=target.sold,
            version=Inventory.version + 1,  # so that `optimistic` notices
        )
        .execution_options(synchronize_session=False)
    )
    return Counters(*before)
