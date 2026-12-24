"""Redis Lua strategy: Redis owns the stock and the holds of a sale (ADR-0002).

Redis always goes first, and it alone decides. Postgres follows: `stream_persister` moves the
counters and the ledger, in the order in which Redis worked. The methods here write to Postgres only
the reservation row, and only when something needs it at once (checkout, payment).

A change in Redis is not undone when the caller's transaction rolls back. Every method can therefore
be repeated with the same reservation id and then finds its own earlier work.
"""

import asyncio
import uuid
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import assert_never

import structlog
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import exists, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    IdempotencyKey,
    IdempotencyStatus,
    InventoryLedger,
    Reservation,
    ReservationStatus,
    Sale,
)
from app.db.redis import UnsafeRedisSettings, check_settings
from app.strategies.base import (
    CustomerLimitReached,
    InventoryStrategy,
    RedisState,
    ReserveCommand,
    Reserved,
    ReserveResult,
    SaleClosed,
    SoldOut,
    StockUnavailable,
)
from app.strategies.queries import upsert_reservations
from app.strategies.redis_stock import (
    EventStream,
    Hold,
    HoldStatus,
    RedisStock,
    ReserveOutcome,
    SaleStock,
)

logger = structlog.stdlib.get_logger(__name__)

# Added to the key retention: a retry just before its key is deleted must still find its work.
RETENTION_MARGIN = timedelta(hours=24)
MAX_CLOCK_DIFFERENCE = timedelta(seconds=1)


def row_for(hold: Hold, status: ReservationStatus | None = None) -> dict[str, object]:
    """The reservation's row in Postgres. A sold hold stays HELD there until its payment is
    recorded: only the transaction that records the money may write CONFIRMED (I4)."""
    if status is None:
        sold = hold.status is HoldStatus.SOLD
        status = ReservationStatus.HELD if sold else ReservationStatus(hold.status)
    return {
        "id": hold.id,
        "tenant_id": hold.tenant_id,
        "sale_id": hold.sale_id,
        "customer_id": hold.customer_id,
        "quantity": hold.quantity,
        "status": status,
        "expires_at": hold.expires_at,
    }


class RedisLuaStrategy(InventoryStrategy):
    name = "redis_lua"
    in_redis = True

    def __init__(
        self, redis: Redis, *, key_retention: timedelta, require_persistence: bool
    ) -> None:
        self._redis = redis
        keep = key_retention + RETENTION_MARGIN
        self._stock = RedisStock(redis, keep_after_end_s=int(keep.total_seconds()))
        self._stream = EventStream(redis)
        self._require_persistence = require_persistence
        self._settings_checked = False
        self._resumed_payments = 0

    @property
    def resumed_payments(self) -> int:
        return self._resumed_payments

    async def start(self) -> None:
        """Refuses to start on a Redis that could lose stock. One that does not answer is checked
        before its first use instead; until then every request gets STOCK_UNAVAILABLE."""
        try:
            await self._check_settings()
        except RedisError as exc:
            logger.warning("redis_not_checked", error=repr(exc))

    async def _check_settings(self) -> None:
        if not self._settings_checked:
            await check_settings(self._redis, require_persistence=self._require_persistence)
            self._settings_checked = True

    @asynccontextmanager
    async def _in_redis(self) -> AsyncIterator[RedisStock]:
        """Whatever goes wrong, the answer is "not now", never "sold out"."""
        try:
            await self._check_settings()
            yield self._stock
        except (RedisError, UnsafeRedisSettings) as exc:
            logger.error("redis_failed", error=repr(exc))
            raise StockUnavailable from exc

    async def warm(self, session: AsyncSession, sale_id: uuid.UUID) -> None:
        async with self._in_redis() as stock:
            sale = (await session.execute(select(Sale).where(Sale.id == sale_id))).scalar_one()
            if sale.stock_epoch is not None and await stock.exists(sale.stock_epoch):
                return
            if await _may_have_sold(session, sale_id):
                # Its keys are gone, or another strategy sold from it. Full stock would be wrong,
                # and what Postgres has may be behind.
                logger.error("warm_refused", sale_id=str(sale_id), reason="stock already used")
                raise StockUnavailable
            await self._compare_clocks(session)
            epoch = uuid.uuid4()
            await stock.create(
                epoch,
                SaleStock(
                    sale_id=sale.id,
                    tenant_id=sale.tenant_id,
                    units=sale.total_units,
                    customer_limit=sale.per_customer_limit,
                    hold_ttl_seconds=sale.hold_ttl_seconds,
                    ends_at=sale.ends_at,
                ),
            )
            # If this does not commit, nothing refers to the new keys, and they time out.
            await session.execute(update(Sale).where(Sale.id == sale_id).values(stock_epoch=epoch))

    async def forget(self, stock_epoch: uuid.UUID) -> None:
        async with self._in_redis() as stock:
            await stock.delete(stock_epoch)

    async def _compare_clocks(self, session: AsyncSession) -> None:
        seconds, _ = await self._redis.time()
        database: datetime = (await session.execute(select(func.clock_timestamp()))).scalar_one()
        difference = abs(database.timestamp() - int(seconds))
        if difference > MAX_CLOCK_DIFFERENCE.total_seconds() + 1:  # `seconds` is cut off
            logger.warning("redis_and_postgres_clocks_differ", seconds=round(difference, 1))

    async def is_sold_out(self, stock_epoch: uuid.UUID) -> bool:
        async with self._in_redis() as stock:
            sold_out = await stock.sold_out(stock_epoch)
        if sold_out is None:
            logger.error("stock_missing_in_redis", stock_epoch=str(stock_epoch))
            raise StockUnavailable
        return sold_out

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        """`session` is not used, so no transaction needs to be open."""
        return await self._reserve(command, sell=False)

    async def _reserve(self, command: ReserveCommand, *, sell: bool) -> ReserveResult:
        if command.stock_epoch is None:  # never warmed, or warmed for another strategy
            logger.error("sale_not_in_redis", sale_id=str(command.sale_id))
            raise StockUnavailable
        async with self._in_redis() as stock:
            while True:
                answer = await stock.reserve(
                    command.stock_epoch,
                    command.reservation_id,
                    command.customer_id,
                    command.quantity,
                    sell=sell,
                )
                if answer.outcome is not ReserveOutcome.CUSTOMER_LIMIT:
                    break
                # The customer's own overdue holds must not count, whether or not the expiry worker
                # has got to them (D23).
                overdue = await stock.customer_due_holds(command.stock_epoch, command.customer_id)
                if not overdue:
                    break
                for reservation_id in overdue:
                    await stock.end_hold(reservation_id, HoldStatus.EXPIRED)
        match answer.outcome:
            case ReserveOutcome.NEW | ReserveOutcome.KNOWN:
                if sell and answer.status is not HoldStatus.SOLD:
                    raise RuntimeError("the reservation of a late payment is always sold")
                if sell and answer.outcome is ReserveOutcome.KNOWN:
                    self._payment_resumed(command.reservation_id)
                return Reserved(answer.expires_at)
            case ReserveOutcome.SOLD_OUT:
                return SoldOut()
            case ReserveOutcome.CUSTOMER_LIMIT:
                return CustomerLimitReached()
            case ReserveOutcome.ENDED:
                return SaleClosed()
            case ReserveOutcome.MISSING:
                logger.error("stock_missing_in_redis", sale_id=str(command.sale_id))
                raise StockUnavailable
            case _:
                assert_never(answer.outcome)

    async def reserve_sold(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        """One script, so a crash cannot leave a paid reservation that is only held."""
        result = await self._reserve(command, sell=True)
        if isinstance(result, Reserved):
            await self._confirm(session, command.reservation_id)
        return result

    async def commit_sale(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        """Also True if Redis sold this hold before: a reservation has one order, so that was an
        earlier delivery of the same order's payment whose transaction did not commit."""
        async with self._in_redis() as stock:
            changed, status = await stock.end_hold(reservation_id, HoldStatus.SOLD)
        if status is not HoldStatus.SOLD:
            return False
        if not changed:
            self._payment_resumed(reservation_id)
        await self._confirm(session, reservation_id)
        return True

    def _payment_resumed(self, reservation_id: uuid.UUID) -> None:
        self._resumed_payments += 1
        logger.warning("interrupted_payment_resumed", reservation_id=str(reservation_id))

    async def _confirm(self, session: AsyncSession, reservation_id: uuid.UUID) -> None:
        async with self._in_redis() as stock:
            hold = await stock.find(reservation_id)
        if hold is None:  # it was there a moment ago
            raise StockUnavailable
        await upsert_reservations(session, [row_for(hold, ReservationStatus.CONFIRMED)])
        status = await session.scalar(
            select(Reservation.status).where(Reservation.id == reservation_id)
        )
        if status != ReservationStatus.CONFIRMED:
            # Postgres has another end for a hold that Redis sold: Redis must have lost data.
            logger.error("sold_hold_ended_in_postgres", reservation_id=str(reservation_id))
            raise StockUnavailable

    async def release(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        return await self._end(reservation_id, HoldStatus.RELEASED)

    async def expire_hold(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        return await self._end(reservation_id, HoldStatus.EXPIRED)

    async def _end(self, reservation_id: uuid.UUID, status: HoldStatus) -> bool:
        async with self._in_redis() as stock:
            changed, _ = await stock.end_hold(reservation_id, status)
        return changed

    async def persist_hold(self, session: AsyncSession, reservation_id: uuid.UUID) -> None:
        async with self._in_redis() as stock:
            hold = await stock.find(reservation_id)
        if hold is None:
            return
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == hold.sale_id))
        if epoch == hold.epoch:  # otherwise the hold is from before a reset
            await upsert_reservations(session, [row_for(hold)])

    async def sold_in_redis(self, reservation_ids: Sequence[uuid.UUID]) -> set[uuid.UUID]:
        if not reservation_ids:
            return set()
        async with self._in_redis() as stock:
            statuses = await stock.statuses(reservation_ids)
        return {
            reservation_id
            for reservation_id, status in zip(reservation_ids, statuses, strict=True)
            if status is HoldStatus.SOLD
        }

    async def sales_with_due_holds(self, session: AsyncSession) -> list[uuid.UUID]:
        async with self._in_redis() as stock:
            return await stock.sales_with_due_holds()

    async def expire_due(self, session: AsyncSession, sale_id: uuid.UUID, limit: int) -> int:
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == sale_id))
        if epoch is None:
            return 0
        async with self._in_redis() as stock:
            due = await stock.due_holds(epoch, limit)
            ended = await asyncio.gather(
                *(stock.end_hold(reservation_id, HoldStatus.EXPIRED) for reservation_id in due)
            )
        return sum(changed for changed, _ in ended)

    async def redis_state(self, session: AsyncSession, sale_id: uuid.UUID) -> RedisState | None:
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == sale_id))
        if epoch is None:
            return None
        async with self._in_redis() as stock:
            counters = await stock.counters(epoch)
            waiting = await self._stream.waiting()
        if counters is None:
            raise StockUnavailable
        return RedisState(counters.available, counters.held, counters.sold, waiting)


async def _may_have_sold(session: AsyncSession, sale_id: uuid.UUID) -> bool:
    """Any sign that units have left this sale's opening stock.

    The keys matter most: a key is saved before Redis is called, so it shows even a reservation that
    never reached Postgres because Redis lost it together with the stream."""
    ledger_rows = (
        select(func.count()).where(InventoryLedger.sale_id == sale_id).scalar_subquery() > 1
    )
    return bool(
        await session.scalar(
            select(
                ledger_rows
                | exists().where(Reservation.sale_id == sale_id)
                | exists().where(
                    IdempotencyKey.sale_id == sale_id,
                    (IdempotencyKey.status == IdempotencyStatus.IN_PROGRESS)
                    | (IdempotencyKey.response_code == 201),
                )
            )
        )
    )
