"""How the whole system is doing, in one look, for the dashboard. It only reads."""

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from redis.asyncio import Redis
from sqlalchemy import ColumnElement, Float, case, cast, func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from app.db.models import (
    Inventory,
    Order,
    OutboxEvent,
    Payment,
    PaymentStatus,
    Reservation,
    ReservationStatus,
    Sale,
    SaleStatus,
)
from app.services.waiting_room import buyers_waiting
from app.strategies.redis_stock import EventStream, RedisStock

# Only these appear by name, so the number of time series stays small.
SALES_SHOWN = 20
SHOWN_AFTER_END = timedelta(hours=1)


@dataclass(frozen=True, slots=True)
class SaleUnits:
    id: uuid.UUID
    available: int
    held: int
    sold: int


@dataclass(frozen=True, slots=True)
class Overview:
    overdue_s: float
    stream_events: int
    stream_lag_s: float
    outbox_events: int
    outbox_lag_s: float
    buyers_waiting: int
    oversold: int  # of the sales below
    orders_to_review: int
    refunds_last_day: int
    sales: list[SaleUnits] = field(default_factory=list)


async def read_overview(session: AsyncSession, redis: Redis) -> Overview:
    promised = (
        select(func.coalesce(func.sum(Reservation.quantity), 0))
        .where(
            Reservation.sale_id == Sale.id,
            Reservation.status.in_([ReservationStatus.HELD, ReservationStatus.CONFIRMED]),
        )
        .correlate(Sale)
        .scalar_subquery()
    )
    running = Sale.status.in_([SaleStatus.LIVE, SaleStatus.SOLD_OUT]) & (Sale.ends_at > func.now())

    def age(moment: InstrumentedAttribute[datetime]) -> ColumnElement[float]:
        """Of the oldest one, in seconds; 0 if there is none."""
        seconds = func.extract("epoch", func.now() - func.min(moment))
        return func.coalesce(cast(seconds, Float), 0.0)

    async with session.begin():
        rows = (
            await session.execute(
                select(
                    Sale.id,
                    Sale.total_units,
                    Sale.stock_epoch,
                    case((running, Sale.waiting_room_enabled), else_=False).label("queue"),
                    Inventory.available,
                    Inventory.held,
                    Inventory.sold,
                    promised.label("promised"),
                )
                .join(Inventory, Inventory.sale_id == Sale.id)
                .where(
                    running
                    | (
                        (Sale.status != SaleStatus.SCHEDULED)
                        & (Sale.ends_at > func.now() - SHOWN_AFTER_END)
                    )
                )
                .order_by(Sale.starts_at.desc(), Sale.id)
                .limit(SALES_SHOWN)
            )
        ).all()
        overdue_s = await session.scalar(
            select(age(Reservation.expires_at))
            .join(Sale, Sale.id == Reservation.sale_id)
            .where(
                Reservation.status == ReservationStatus.HELD,
                Reservation.expires_at <= func.now(),
                Sale.stock_epoch.is_(None),  # Redis answers for the others
            )
        )
        outbox = (
            await session.execute(
                select(func.count(), age(OutboxEvent.created_at)).where(
                    OutboxEvent.published_at.is_(None)
                )
            )
        ).one()
        to_review = await session.scalar(
            select(func.count()).select_from(Order).where(Order.review_reason.is_not(None))
        )
        refunds = await session.scalar(
            select(func.count())
            .select_from(Payment)
            .where(
                Payment.status == PaymentStatus.REFUND_REQUIRED,
                Payment.created_at > func.now() - timedelta(days=1),
            )
        )

    stock = RedisStock(redis, keep_after_end_s=0)  # only read here
    sales = []
    for row in rows:
        units = SaleUnits(row.id, row.available, row.held, row.sold)
        if row.stock_epoch is not None and (now := await stock.counters(row.stock_epoch)):
            units = SaleUnits(row.id, now.available, now.held, now.sold)
        sales.append(units)
    epochs = [row.stock_epoch for row in rows if row.stock_epoch is not None]
    stream = EventStream(redis)
    _, lag = await stream.backlog()
    return Overview(
        overdue_s=max(overdue_s or 0, await stock.oldest_overdue_s(epochs)),
        stream_events=await stream.waiting(),
        stream_lag_s=max(0, lag.total_seconds()),
        outbox_events=outbox[0],
        outbox_lag_s=outbox[1],
        buyers_waiting=await buyers_waiting(redis, [row.id for row in rows if row.queue]),
        oversold=sum(
            max(0, row.promised - row.total_units, row.sold - row.total_units) for row in rows
        ),
        orders_to_review=to_review or 0,
        refunds_last_day=refunds or 0,
        sales=sales,
    )
