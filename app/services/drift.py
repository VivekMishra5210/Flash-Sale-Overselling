"""Finding drift: places where the stores disagree by more than work still under way (ADR-0006).

Nothing here changes stock. `reconcile.py` decides what to do about a finding.

`redis_lua`: Postgres is always a little behind. How much is not guessed but calculated: Postgres
knows the last stream entry it has applied, so its counters plus the events after that entry must
equal the counters in Redis, to the unit, at any moment. What totals cannot show, the comparison of
single reservations does.

The other strategies: counters, ledger and reservations change in one transaction, so one statement
sees them agree or finds real drift.
"""

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import structlog
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    DriftAction,
    DriftKind,
    DriftReport,
    IdempotencyKey,
    Inventory,
    InventoryLedger,
    LedgerEvent,
    Reservation,
    ReservationStatus,
    Sale,
    SaleStatus,
    StreamPosition,
)
from app.observability.metrics import DRIFT
from app.services.stream import MOVES, lock_persister
from app.strategies.redis_stock import (
    Counters,
    EventStream,
    HoldStatus,
    RedisStock,
    entry_order,
)

logger = structlog.stdlib.get_logger(__name__)

# How often every single reservation is compared; also after every restart of Redis.
RESERVATIONS_EVERY = timedelta(seconds=60)
EXAMPLES = 10


@dataclass(frozen=True, slots=True)
class Drift:
    kind: DriftKind
    details: dict[str, Any]


def as_dict(counters: Counters) -> dict[str, int]:
    return {"available": counters.available, "held": counters.held, "sold": counters.sold}


# --- Stock in Redis ---


async def compare_counters(
    session: AsyncSession, stock: RedisStock, stream: EventStream, sale_id: uuid.UUID
) -> Drift | None:
    """In its own transaction, which keeps the persister out: Postgres stands still, so the events
    it lacks are exactly those after its position. Selling goes on."""
    async with session.begin():
        await lock_persister(session)
        row = (
            await session.execute(
                select(
                    Sale.stock_epoch,
                    Inventory.available,
                    Inventory.held,
                    Inventory.sold,
                    func.coalesce(StreamPosition.last_entry_id, "0-0").label("position"),
                )
                .join(Inventory, Inventory.sale_id == Sale.id)
                .outerjoin(StreamPosition, StreamPosition.epoch == Sale.stock_epoch)
                .where(Sale.id == sale_id)
            )
        ).one()
        if row.stock_epoch is None:
            return None
        applied = Counters(row.available, row.held, row.sold)
        snapshot = await stock.snapshot(row.stock_epoch)
        if snapshot.counters is None:
            return Drift(DriftKind.STOCK_MISSING, {"postgres": as_dict(applied)})
        if entry_order(row.position) > entry_order(snapshot.last_entry_id):
            return Drift(
                DriftKind.REDIS_BEHIND,
                {
                    "applied_until": row.position,
                    "stream_ends_at": snapshot.last_entry_id,
                    "postgres": as_dict(applied),
                    "redis": as_dict(snapshot.counters),
                },
            )
        available, held, sold = row.available, row.held, row.sold
        waiting = 0
        async for event in stream.events_between(
            row.stock_epoch, row.position, snapshot.last_entry_id
        ):
            quantity = int(event["quantity"])
            moves = MOVES[LedgerEvent(event["type"])]
            available += moves[0] * quantity
            held += moves[1] * quantity
            sold += moves[2] * quantity
            waiting += 1
    expected = Counters(available, held, sold)
    if expected == snapshot.counters:
        return None
    return Drift(
        DriftKind.COUNTERS,
        {
            "postgres": as_dict(applied),
            "events_waiting": waiting,
            "expected_in_redis": as_dict(expected),
            "redis": as_dict(snapshot.counters),
        },
    )


async def compare_reservations(
    session: AsyncSession, stock: RedisStock, sale_id: uuid.UUID, *, force: bool = False
) -> Drift | None:
    """Everything Postgres knows about a reservation must be in Redis, or Redis must be further.

    Postgres is read first. A reservation is always in Redis before Postgres hears of it, so one
    that Redis does not have was lost; lag cannot look like this."""
    run_id = await stock.run_id()  # first: a restart during the comparison must count as new
    async with session.begin():
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == sale_id))
        if epoch is None:
            return None
        checked = await session.scalar(
            select(StreamPosition.epoch).where(
                StreamPosition.epoch == epoch,
                StreamPosition.checked_run_id == run_id,
                StreamPosition.checked_at > func.now() - RESERVATIONS_EVERY,
            )
        )
        if checked is not None and not force:
            return None
        promises = await read_promises(session, sale_id)
    in_redis = await stock.statuses_in(epoch, [promise.id for promise in promises])
    wrong = [
        {"id": str(promise.id), "postgres": promise.status, "redis": found}
        for promise, found in zip(promises, in_redis, strict=True)
        if found is None or promise.fixed_status not in (None, found)
    ]
    async with session.begin():
        # A reset or a rebuild in between would make every reservation look wrong.
        if await session.scalar(select(Sale.stock_epoch).where(Sale.id == sale_id)) != epoch:
            return None
        if not wrong:
            await note_comparison(session, sale_id, epoch, run_id)
    if not wrong:
        return None
    return Drift(
        DriftKind.RESERVATIONS,
        {"compared": len(promises), "wrong": len(wrong), "examples": wrong[:EXAMPLES]},
    )


async def note_comparison(
    session: AsyncSession, sale_id: uuid.UUID, epoch: uuid.UUID, run_id: str
) -> None:
    note = insert(StreamPosition).values(
        epoch=epoch, sale_id=sale_id, checked_run_id=run_id, checked_at=func.now()
    )
    await session.execute(
        note.on_conflict_do_update(
            index_elements=[StreamPosition.epoch],
            set_={
                "checked_run_id": note.excluded.checked_run_id,
                "checked_at": note.excluded.checked_at,
            },
        )
    )


@dataclass(frozen=True, slots=True)
class Promise:
    """A reservation as Postgres can prove it: by its row, or by the 201 stored with its key."""

    id: uuid.UUID
    tenant_id: uuid.UUID
    customer_id: str
    quantity: int
    expires_at: datetime
    status: str
    sold: bool  # by the ledger, or because its payment is recorded
    has_row: bool

    @property
    def fixed_status(self) -> HoldStatus | None:
        """What Redis must say. None: it may be anything, because Postgres may be behind."""
        if self.sold:
            return HoldStatus.SOLD
        if self.status in (ReservationStatus.EXPIRED, ReservationStatus.RELEASED):
            return HoldStatus(self.status)
        return None


async def read_promises(session: AsyncSession, sale_id: uuid.UUID) -> Sequence[Promise]:
    """Inside the caller's transaction. Rows come second: a reservation whose row appears between
    the two statements is then found twice, not never."""
    answer = IdempotencyKey.response_body
    from_keys = (
        await session.execute(
            select(
                IdempotencyKey.reservation_id,
                IdempotencyKey.tenant_id,
                IdempotencyKey.customer_id,
                answer["quantity"].as_integer().label("quantity"),
                answer["expires_at"].astext.label("expires_at"),
            ).where(
                IdempotencyKey.sale_id == sale_id,
                IdempotencyKey.reservation_id.is_not(None),
                IdempotencyKey.response_code == 201,
            )
        )
    ).all()
    sold_in_ledger = (
        select(InventoryLedger.id)
        .where(
            InventoryLedger.reservation_id == Reservation.id,
            InventoryLedger.event_type == LedgerEvent.SOLD,
        )
        .exists()
    )
    rows = (
        await session.execute(
            select(
                Reservation.id,
                Reservation.tenant_id,
                Reservation.customer_id,
                Reservation.quantity,
                Reservation.expires_at,
                Reservation.status,
                ((Reservation.status == ReservationStatus.CONFIRMED) | sold_in_ledger).label(
                    "sold"
                ),
            )
            .where(Reservation.sale_id == sale_id)
            .order_by(Reservation.id)
        )
    ).all()
    promises = {row.id: Promise(*row, has_row=True) for row in rows}
    for key in from_keys:
        if key.reservation_id not in promises:
            promises[key.reservation_id] = Promise(
                key.reservation_id,
                key.tenant_id,
                key.customer_id,
                key.quantity,
                datetime.fromisoformat(key.expires_at),
                ReservationStatus.HELD,
                sold=False,
                has_row=False,
            )
    return list(promises.values())


# --- Stock in Postgres ---


@dataclass(frozen=True, slots=True)
class PostgresStock:
    tenant_id: uuid.UUID
    total_units: int
    counters: Counters
    promised: Counters  # calculated from the reservations; `available` may be negative
    ledger: Counters  # the ledger, added up
    sale_status: str

    @property
    def drift(self) -> Drift | None:
        numbers = {
            "total_units": self.total_units,
            "inventory": as_dict(self.counters),
            "reservations": as_dict(self.promised),
            "ledger": as_dict(self.ledger),
        }
        if self.promised.available < 0:
            return Drift(DriftKind.OVERSOLD, {"units": -self.promised.available, **numbers})
        if not self.counters == self.promised == self.ledger:
            return Drift(DriftKind.COUNTERS, numbers)
        return None

    @property
    def fitting_status(self) -> SaleStatus | None:
        """What `sales.status` should be instead, if anything. It changes in the transaction that
        changes `available`, also for redis_lua, so lag cannot part them. A sale that has not begun
        or is over is left alone."""
        if self.sale_status not in (SaleStatus.LIVE, SaleStatus.SOLD_OUT):
            return None
        fits = SaleStatus.LIVE if self.counters.available else SaleStatus.SOLD_OUT
        return None if fits == self.sale_status else fits


async def read_postgres_stock(session: AsyncSession, sale_id: uuid.UUID) -> PostgresStock:
    """One statement, so one moment: every transaction of a Postgres strategy is in it completely or
    not at all."""

    def units(status: ReservationStatus) -> Any:
        return (
            select(func.coalesce(func.sum(Reservation.quantity), 0))
            .where(Reservation.sale_id == Sale.id, Reservation.status == status)
            .scalar_subquery()
        )

    def replayed(delta: Any) -> Any:
        return (
            select(func.coalesce(func.sum(delta), 0))
            .where(InventoryLedger.sale_id == Sale.id)
            .scalar_subquery()
        )

    row = (
        await session.execute(
            select(
                Sale.tenant_id,
                Sale.total_units,
                Sale.status,
                Inventory.available,
                Inventory.held,
                Inventory.sold,
                units(ReservationStatus.HELD).label("promised_held"),
                units(ReservationStatus.CONFIRMED).label("promised_sold"),
                replayed(InventoryLedger.delta_available).label("ledger_available"),
                replayed(InventoryLedger.delta_held).label("ledger_held"),
                replayed(InventoryLedger.delta_sold).label("ledger_sold"),
            )
            .join(Inventory, Inventory.sale_id == Sale.id)
            .where(Sale.id == sale_id)
        )
    ).one()
    left = row.total_units - row.promised_held - row.promised_sold
    return PostgresStock(
        row.tenant_id,
        row.total_units,
        Counters(row.available, row.held, row.sold),
        Counters(left, row.promised_held, row.promised_sold),
        Counters(row.ledger_available, row.ledger_held, row.ledger_sold),
        row.status,
    )


# --- Reports ---


@dataclass(frozen=True, slots=True)
class DriftSummary:
    paused: bool
    repaired: int
    reported: int
    dismissed: int


async def summary(session: AsyncSession, sale_id: uuid.UUID) -> DriftSummary:
    """Since the sale exists, resets included."""

    def reports(action: DriftAction) -> Any:
        return (
            select(func.count())
            .where(DriftReport.sale_id == Sale.id, DriftReport.action == action)
            .scalar_subquery()
        )

    async with session.begin():
        row = (
            await session.execute(
                select(
                    Sale.stock_paused_at.is_not(None),
                    reports(DriftAction.REPAIRED),
                    reports(DriftAction.REPORTED),
                    reports(DriftAction.DISMISSED),
                ).where(Sale.id == sale_id)
            )
        ).one()
    return DriftSummary(*row)


async def report(
    session: AsyncSession, sale_id: uuid.UUID, drift: Drift, action: DriftAction
) -> None:
    """Inside the caller's transaction, so a repair and its report exist together or not at all. A
    finding that is only reported is saved again only when its numbers change."""
    if action is DriftAction.REPORTED:
        last = (
            await session.execute(
                select(DriftReport.kind, DriftReport.action, DriftReport.details)
                .where(DriftReport.sale_id == sale_id)
                .order_by(DriftReport.id.desc())
                .limit(1)
            )
        ).one_or_none()
        if last is not None and tuple(last) == (drift.kind, action, drift.details):
            return
    DRIFT.labels(drift.kind, action).inc()
    tenant_id = select(Sale.tenant_id).where(Sale.id == sale_id).scalar_subquery()
    await session.execute(
        insert(DriftReport).values(
            tenant_id=tenant_id,
            sale_id=sale_id,
            kind=drift.kind,
            action=action,
            details=drift.details,
        )
    )
    log = logger.warning if action is DriftAction.DISMISSED else logger.error
    log("inventory_drift", sale_id=str(sale_id), kind=drift.kind, action=action, **drift.details)
