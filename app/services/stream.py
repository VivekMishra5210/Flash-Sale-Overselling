"""Brings what Redis decided into Postgres: reservations, ledger, counters and the sale's status
(ADR-0002). The only code that moves the counters of a sale whose stock is in Redis.

Two things make it exact:
- Order. One persister at a time reads the stream from its oldest unfinished entry. The counters are
  therefore always what Redis had at some earlier moment. Two at once could apply the reservation of
  a unit before the release that made it free, and `available` would go below zero.
- Once. The ledger takes each event of a reservation once, and the counters move only by the ledger
  rows that were really inserted. So reading an entry again is harmless.

The same transaction notes the last entry applied, per epoch. So the reconciler knows exactly which
events Postgres still lacks (services/drift.py).
"""

import uuid
from collections import defaultdict
from collections.abc import Sequence

import structlog
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import (
    Inventory,
    InventoryLedger,
    LedgerEvent,
    Sale,
    SaleStatus,
    StreamPosition,
)
from app.strategies.queries import change_sale_status, upsert_reservations
from app.strategies.redis_lua import row_for
from app.strategies.redis_stock import EventStream, Hold, HoldStatus

logger = structlog.stdlib.get_logger(__name__)

# Any number that no other advisory lock of this database uses.
PERSISTER_LOCK = 0x464C4153  # "FLAS"

# (available, held, sold) per unit
MOVES = {
    LedgerEvent.RESERVED: (-1, 1, 0),
    LedgerEvent.RELEASED: (1, -1, 0),
    LedgerEvent.EXPIRED: (1, -1, 0),
    LedgerEvent.SOLD: (0, -1, 1),
}


async def lock_persister(session: AsyncSession) -> None:
    """Wait until no persister is working, and keep them out until this transaction ends."""
    await session.execute(select(func.pg_advisory_xact_lock(PERSISTER_LOCK)))


async def persist_next(session: AsyncSession, stream: EventStream, limit: int) -> int:
    """Apply the next entries, oldest first; return how many were read. 0 also if another persister
    is working.

    The lock belongs to the same transaction as the writes. A persister that was cut off from
    Postgres has lost both, so it cannot write after another one has taken over."""
    async with session.begin():
        if not await session.scalar(select(func.pg_try_advisory_xact_lock(PERSISTER_LOCK))):
            return 0
        entries = await stream.read(limit)
        if entries:
            await _apply(session, entries)
    # Only after the commit. If we die before this, the entries are read again and change nothing.
    if entries:
        await stream.acknowledge([entry_id for entry_id, _ in entries])
    return len(entries)


async def _apply(session: AsyncSession, entries: Sequence[tuple[str, dict[str, str]]]) -> None:
    epochs = {
        sale_id: epoch
        for sale_id, epoch in await session.execute(
            select(Sale.id, Sale.stock_epoch).where(
                Sale.id.in_({uuid.UUID(event["sale_id"]) for _, event in entries})
            )
        )
    }
    rows = {}
    ledger = []
    positions = {}
    ignored = 0
    for entry_id, event in entries:
        kind = LedgerEvent(event["type"])
        status = HoldStatus.HELD if kind is LedgerEvent.RESERVED else HoldStatus(kind)
        hold = Hold.parse(event["reservation_id"], event, status)
        if epochs.get(hold.sale_id) != hold.epoch:  # from before a reset of the sale
            ignored += 1
            continue
        rows[hold.id] = row_for(hold)  # the last event of a reservation in this batch counts
        positions[hold.epoch] = (hold.sale_id, entry_id)  # in stream order, so the last one stays
        available, held, sold = MOVES[kind]
        ledger.append(
            {
                "tenant_id": hold.tenant_id,
                "sale_id": hold.sale_id,
                "reservation_id": hold.id,
                "event_type": kind,
                "delta_available": available * hold.quantity,
                "delta_held": held * hold.quantity,
                "delta_sold": sold * hold.quantity,
            }
        )
    if ignored:
        logger.warning("events_of_an_old_epoch_ignored", count=ignored)
    if not ledger:
        return

    position = insert(StreamPosition).values(
        [
            {"epoch": epoch, "sale_id": sale_id, "last_entry_id": entry_id}
            for epoch, (sale_id, entry_id) in positions.items()
        ]
    )
    await session.execute(
        position.on_conflict_do_update(
            index_elements=[StreamPosition.epoch],
            set_={"last_entry_id": position.excluded.last_entry_id},
        )
    )
    # Lock order, as everywhere: reservation -> inventory -> sale.
    await upsert_reservations(session, list(rows.values()))
    new = await session.execute(
        insert(InventoryLedger)
        .values(ledger)
        .on_conflict_do_nothing(
            index_elements=[InventoryLedger.reservation_id, InventoryLedger.event_type]
        )
        .returning(
            InventoryLedger.sale_id,
            InventoryLedger.delta_available,
            InventoryLedger.delta_held,
            InventoryLedger.delta_sold,
        )
    )
    moves: dict[uuid.UUID, list[int]] = defaultdict(lambda: [0, 0, 0])
    for sale_id, *deltas in new:
        moves[sale_id] = [
            total + delta for total, delta in zip(moves[sale_id], deltas, strict=True)
        ]
    for sale_id, (available, held, sold) in sorted(moves.items()):
        left = await session.scalar(
            update(Inventory)
            .where(Inventory.sale_id == sale_id)
            .values(
                available=Inventory.available + available,
                held=Inventory.held + held,
                sold=Inventory.sold + sold,
                version=Inventory.version + 1,
            )
            .returning(Inventory.available)
        )
        if left == 0:
            await change_sale_status(session, sale_id, SaleStatus.LIVE, SaleStatus.SOLD_OUT)
        else:
            await change_sale_status(session, sale_id, SaleStatus.SOLD_OUT, SaleStatus.LIVE)
