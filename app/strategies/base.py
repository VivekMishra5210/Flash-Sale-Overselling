"""The interface every inventory strategy implements (ADR-0001).

The calling service owns the transaction: a strategy works on the session it is given and never
commits or rolls back. That lets the service put other rows (idempotency key, ledger, outbox) in
the same transaction as the counter change.

`redis_lua` is the exception (ADR-0002): its stock changes happen in Redis at once, and a rollback
does not undo them. Instead, all its methods can be repeated with the same reservation id.
"""

import uuid
from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError


@dataclass(frozen=True, slots=True)
class ReserveCommand:
    sale_id: uuid.UUID
    tenant_id: uuid.UUID
    customer_id: str
    quantity: int
    reservation_id: uuid.UUID
    expires_at: datetime
    per_customer_limit: int
    stock_epoch: uuid.UUID | None = None  # `sales.stock_epoch`: set if Redis owns the stock


@dataclass(frozen=True, slots=True)
class Reserved:
    expires_at: datetime | None = None  # if the strategy set the deadline itself


@dataclass(frozen=True, slots=True)
class SoldOut:
    """Fewer than the requested units are available."""


@dataclass(frozen=True, slots=True)
class CustomerLimitReached:
    pass


@dataclass(frozen=True, slots=True)
class Conflict:
    """Lost to concurrent writers after bounded retries; the client may try again."""


@dataclass(frozen=True, slots=True)
class SaleClosed:
    """The sale ended, by the clock of the store that owns the stock."""


ReserveResult = Reserved | SoldOut | CustomerLimitReached | Conflict | SaleClosed


class StockUnavailable(AppError):
    """The stock cannot be read or changed safely right now. Never means "sold out"."""

    def __init__(self) -> None:
        super().__init__(
            code="STOCK_UNAVAILABLE",
            status=503,
            title="Stock temporarily unavailable",
            detail="Nothing was decided; try again with the same Idempotency-Key.",
            extensions={"retryable": True},
            headers={"Retry-After": "1"},
        )


@dataclass(frozen=True, slots=True)
class RedisState:
    """What Redis says about a sale, to compare with Postgres."""

    available: int
    held: int
    sold: int
    waiting_events: int  # in the stream, for all sales; 0 = Postgres has everything


@dataclass(frozen=True, slots=True)
class UnitsLeft:
    available: int
    held: int  # may come back


@dataclass(slots=True)
class ContentionStats:
    """Counted since the process started."""

    conflicts: int = 0  # attempts lost to another writer
    retries: int = 0  # attempts made after a lost one


class InventoryStrategy(Protocol):
    """Strategies inherit from this explicitly, so methods with a body here are defaults."""

    @property
    def name(self) -> str: ...

    @property
    def contention(self) -> ContentionStats | None:
        """None for strategies that never retry."""
        return None

    @property
    def in_redis(self) -> bool:
        """Redis owns the stock, so nothing here is undone by a rollback."""
        return False

    @property
    def loses_updates(self) -> bool:
        """Built to show a bug. The reconciler reports what it breaks and repairs nothing, because a
        repair would hide the evidence."""
        return False

    @property
    def resumed_payments(self) -> int | None:
        """Payments finished by a repeated webhook, after Redis had sold the units but Postgres did
        not commit. Since the process started; None if that cannot happen."""
        return None

    async def start(self) -> None:
        """Once per process, before the first use."""
        return None

    async def warm(self, session: AsyncSession, sale_id: uuid.UUID) -> None:
        """Prepare a sale before it goes live. The caller has locked the sale. Never refills one
        that may have sold something."""
        return None

    async def forget(self, stock_epoch: uuid.UUID) -> None:
        """After an admin reset: remove the stock that no sale refers to any more."""
        return None

    async def is_sold_out(self, stock_epoch: uuid.UUID) -> bool:
        """`in_redis` only; the others go by `sales.status`."""
        return False

    async def require_open(
        self, session: AsyncSession, sale_id: uuid.UUID, stock_epoch: uuid.UUID | None
    ) -> None:
        """Inside the transaction that saves a result: raises StockUnavailable unless the sale still
        has the stock the caller worked with, and keeps it so until the commit (ADR-0006).
        Nothing to check for stock in Postgres: that is part of the same transaction."""
        return None

    def guard(self, sale_id: uuid.UUID) -> AbstractAsyncContextManager[None]:
        """Entered by the service before the transaction and left after its commit or rollback."""
        return nullcontext()

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        """Move units from available to held and insert the HELD reservation, or change nothing.

        "Change nothing" must hold even if the caller then commits."""
        ...

    async def release(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        """Return the units of a live hold. False, changing nothing, if it is not live (any more).

        The service must be inside `guard()` for the hold's sale."""
        ...

    async def commit_sale(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        """The hold is paid: move its units from held to sold and confirm the reservation. False,
        changing nothing, if the hold is not live (any more). The service must be inside `guard()`.
        """
        ...

    async def reserve_sold(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        """For units that are already paid for: reserve and sell them, or change nothing."""
        result = await self.reserve(session, command)
        if isinstance(result, Reserved) and not await self.commit_sale(
            session, command.reservation_id
        ):
            raise RuntimeError("a hold made in this transaction must be live")
        return result

    async def knows_reservation(self, stock_epoch: uuid.UUID, reservation_id: uuid.UUID) -> bool:
        """`in_redis` only: whether an earlier attempt made this reservation in this stock."""
        return False

    async def units_left(self, session: AsyncSession, sale_id: uuid.UUID) -> UnitsLeft | None:
        """What the waiting room goes by. A moment later it may be different, so it decides nothing
        about a unit. None if it cannot be known at the moment, for example during a rebuild."""
        ...

    async def persist_hold(self, session: AsyncSession, reservation_id: uuid.UUID) -> None:
        """Make sure Postgres has the reservation's row, with its current status. Only `in_redis`
        strategies can be ahead of Postgres. Raises StockUnavailable if Redis lost the hold."""
        return None

    async def sold_in_redis(self, reservation_ids: Sequence[uuid.UUID]) -> set[uuid.UUID]:
        """Those of the reservations that Redis has sold, whether or not Postgres knows it yet."""
        return set()

    async def redis_state(self, session: AsyncSession, sale_id: uuid.UUID) -> RedisState | None:
        """None if Redis does not own the sale's stock."""
        return None

    async def expire_hold(self, session: AsyncSession, reservation_id: uuid.UUID) -> bool:
        """Like `expire_due`, for one hold. False, changing nothing, unless it is overdue and still
        waiting for the expiry worker. The service must be inside `guard()`."""
        ...

    async def sales_with_due_holds(self, session: AsyncSession) -> list[uuid.UUID]: ...

    async def expire_due(self, session: AsyncSession, sale_id: uuid.UUID, limit: int) -> int:
        """Return the units of up to `limit` overdue holds of one sale; return how many holds.

        One sale per call, so the caller can isolate failures, and because Redis will keep its
        holds per sale (Phase 6)."""
        ...
