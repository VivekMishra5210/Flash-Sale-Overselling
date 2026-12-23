"""Idempotency keys: the same request with the same key gets the same answer (plan 8.5, ADR-0003).

Used inside the caller's transaction: the key, the state change and the stored answer commit
together or not at all. There is never a key without a result, or a result without its key.
"""

import hashlib
import json
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel
from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError, Rejection
from app.db.models import IdempotencyKey, IdempotencyStatus

REPLAYED_HEADER = "Idempotency-Replayed"


@dataclass(frozen=True, slots=True)
class IdempotentRequest:
    tenant_id: uuid.UUID
    customer_id: str
    key: str
    sale_id: uuid.UUID
    request_hash: str


@dataclass(frozen=True, slots=True)
class Outcome:
    """A final answer: a success body, or the parts of a problem response."""

    code: int
    body: dict[str, Any]
    replayed: bool

    def raise_if_rejected(self) -> None:
        """Call after the commit: raising inside the transaction would roll the answer back."""
        if self.code >= 400:
            raise Rejection(
                status=self.code,
                headers={REPLAYED_HEADER: "true"} if self.replayed else None,
                **self.body,
            )


def hash_request(method: str, path: str, body: dict[str, Any]) -> str:
    """`body` is the validated body with its defaults, so JSON spacing, key order and leaving out
    a default do not make a request look different."""
    canonical = json.dumps([method, path, body], sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def run_in_transaction(
    session: AsyncSession,
    request: IdempotentRequest,
    success_code: int,
    operation: Callable[[], Awaitable[BaseModel]],
    known_rejection: Rejection | None = None,
) -> Outcome:
    """Run `operation` once per key, inside the caller's open transaction.

    A `Rejection` is an answer like any other: it is stored, and the caller commits it. Any other
    exception propagates and rolls the key back, so the client can try again with the same key.

    `known_rejection`: the answer for a new key is already certain, so it is stored with the key in
    one statement and `operation` does not run. Most requests of a flash sale end like this."""
    known = _rejected(known_rejection) if known_rejection else None
    # The row's IN_PROGRESS state is never visible to others: it is completed before the commit.
    # A concurrent duplicate waits here until this transaction ends (test_postgres_locking.py).
    claimed = await session.scalar(
        insert(IdempotencyKey)
        .values(
            tenant_id=request.tenant_id,
            customer_id=request.customer_id,
            key=request.key,
            sale_id=request.sale_id,
            request_hash=request.request_hash,
            status=IdempotencyStatus.COMPLETED if known else IdempotencyStatus.IN_PROGRESS,
            locked_until=None if known else func.now(),
            response_code=known.code if known else None,
            response_body=known.body if known else None,
        )
        .on_conflict_do_nothing()
        .returning(IdempotencyKey.key)
    )
    if claimed is None:
        return await _stored_outcome(session, request)
    if known:
        return known
    try:
        outcome = Outcome(success_code, (await operation()).model_dump(mode="json"), False)
    except Rejection as exc:
        outcome = _rejected(exc)
    await session.execute(
        update(IdempotencyKey)
        .where(*_is(request))
        .values(
            status=IdempotencyStatus.COMPLETED,
            locked_until=None,
            response_code=outcome.code,
            response_body=outcome.body,
        )
    )
    return outcome


async def _stored_outcome(session: AsyncSession, request: IdempotentRequest) -> Outcome:
    """The answer to an earlier request with this key, or an error if there is none to give."""
    row = (
        await session.execute(
            select(
                IdempotencyKey.request_hash,
                IdempotencyKey.status,
                IdempotencyKey.response_code,
                IdempotencyKey.response_body,
            ).where(*_is(request))
        )
    ).one_or_none()
    if row is not None and row.request_hash != request.request_hash:
        raise AppError(
            code="IDEMPOTENCY_KEY_REUSED",
            status=422,
            title="Idempotency-Key already used",
            detail="This key was used for a different request. Use a new key for a new request.",
        )
    # No row: it was deleted after our INSERT ran into it. The client's retry starts fresh.
    if row is None or row.status != IdempotencyStatus.COMPLETED:
        raise AppError(
            code="REQUEST_IN_PROGRESS",
            status=409,
            title="Request in progress",
            detail="A request with this key is still being processed; try again shortly.",
            extensions={"retryable": True},
        )
    return Outcome(row.response_code, row.response_body, replayed=True)


def _rejected(exc: Rejection) -> Outcome:
    # Without request_id and instance: the error handler adds those of the current request.
    body = {
        "code": exc.code,
        "title": exc.title,
        "detail": exc.detail,
        "extensions": exc.extensions,
    }
    return Outcome(exc.status, body, replayed=False)


def _is(request: IdempotentRequest) -> tuple[Any, ...]:
    return (
        IdempotencyKey.tenant_id == request.tenant_id,
        IdempotencyKey.customer_id == request.customer_id,
        IdempotencyKey.key == request.key,
    )
