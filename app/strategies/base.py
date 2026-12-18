"""The interface every inventory strategy implements (ADR-0001).

The calling service owns the transaction: a strategy works on the session it is given and never
commits or rolls back. That lets the service put other rows (idempotency key, ledger, outbox) in
the same transaction as the counter change.

`release`, `commit_sale` and `expire_due` join this protocol in the phases that first use them.
"""

import uuid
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


class InventoryStrategy(Protocol):
    @property
    def name(self) -> str: ...

    async def warm(self, sale_id: uuid.UUID) -> None:
        """Prepare a sale before it goes live (e.g. load Redis counters)."""
        ...

    async def reserve(self, session: AsyncSession, command: ReserveCommand) -> ReserveResult:
        """Move units from available to held and insert the HELD reservation, or change nothing."""
        ...
