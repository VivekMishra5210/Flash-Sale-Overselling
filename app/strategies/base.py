"""The interface every inventory strategy implements (ADR-0001).

The calling service owns the transaction: a strategy works on the session it is given and never
commits or rolls back. That lets the service put other rows (idempotency key, ledger, outbox) in
the same transaction as the counter change.
"""

import uuid
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True, slots=True)
class ReserveCommand:
    sale_id: uuid.UUID
    tenant_id: uuid.UUID
    customer_id: str
    quantity: int
    reservation_id: uuid.UUID
    expires_at: datetime
    per_customer_limit: int


@dataclass(frozen=True, slots=True)
class Reserved:
    pass


@dataclass(frozen=True, slots=True)
class SoldOut:
    """Fewer than the requested units are available."""


@dataclass(frozen=True, slots=True)
class CustomerLimitReached:
    pass


@dataclass(frozen=True, slots=True)
class Conflict:
    """Lost to concurrent writers after bounded retries; the client may try again."""


ReserveResult = Reserved | SoldOut | CustomerLimitReached | Conflict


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

    async def warm(self, sale_id: uuid.UUID) -> None:
        """Prepare a sale before it goes live (e.g. load Redis counters)."""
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
