"""Idempotency keys: the same request with the same key gets the same answer (plan 8.5, ADR-0003).

Two modes:
- `run_in_transaction`: the key, the state change and the stored answer commit together or not at
  all. For work that is only database statements.
- `acquire_lease` ... `complete_lease`: for work that includes something a transaction cannot undo,
  such as calling a payment provider. The key is committed first, as IN_PROGRESS with a lease. If
  the owner dies, the lease runs out and a repeated request takes over, so everything done under a
  lease must be safe to do again. Used by checkout, and by reserve when Redis owns the stock.
"""

import hashlib
import json
import math
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from pydantic import BaseModel
from sqlalchemy import delete, func, or_, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError, Rejection
from app.db.models import IdempotencyKey, IdempotencyStatus

REPLAYED_HEADER = "Idempotency-Replayed"
LEASE = timedelta(seconds=30)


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


@dataclass(frozen=True, slots=True)
class Lease:
    request: IdempotentRequest
    # Also proves ownership: a takeover always sets a later time, so a former owner's value no
    # longer matches.
    locked_until: datetime
    # The reservation this request makes: the same one for everybody who ever owns the key.
    reservation_id: uuid.UUID | None = None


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
    refuse_new: AppError | None = None,
) -> Outcome:
    """Run `operation` once per key, inside the caller's open transaction.

    A `Rejection` is an answer like any other: it is stored, and the caller commits it. Any other
    exception propagates and rolls the key back, so the client can try again with the same key.

    `known_rejection`: the answer for a new key is already certain, so it is stored with the key in
    one statement and `operation` does not run. Most requests of a flash sale end like this.

    `refuse_new`: raised if the key is new; an earlier answer is still replayed. Checked here and
    not before, because only the INSERT waits for a first request that has not committed yet."""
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
    if refuse_new:
        raise refuse_new
    if known:
        return known
    return await _run_and_store(session, request, success_code, operation)


async def acquire_lease(
    session: AsyncSession,
    request: IdempotentRequest,
    *,
    reservation_id: uuid.UUID | None = None,
    known_rejection: Rejection | None = None,
    refuse_new: AppError | None = None,
) -> Lease | Outcome:
    """In its own short transaction: the right to do the work, or the stored answer.

    Takes over a lease that has run out. Raises REQUEST_IN_PROGRESS while another request's lease
    is live.

    `reservation_id` is saved with a new key. A takeover gets the one saved first, because the
    former owner may have used it already. `known_rejection`: as in `run_in_transaction`, for a new
    key only; an unfinished one may hide a success, so its work is done again. `refuse_new`: as in
    `run_in_transaction`; so a lease in spite of it is always a takeover."""
    known = _rejected(known_rejection) if known_rejection else None
    async with session.begin():
        new = (
            insert(IdempotencyKey)
            .values(
                tenant_id=request.tenant_id,
                customer_id=request.customer_id,
                key=request.key,
                sale_id=request.sale_id,
                request_hash=request.request_hash,
                status=IdempotencyStatus.COMPLETED if known else IdempotencyStatus.IN_PROGRESS,
                locked_until=None if known else func.now() + LEASE,
                response_code=known.code if known else None,
                response_body=known.body if known else None,
                reservation_id=None if known else reservation_id,
            )
            .on_conflict_do_nothing()
            .returning(IdempotencyKey.locked_until, IdempotencyKey.reservation_id)
        )
        row = (await session.execute(new)).one_or_none()
        if row is not None and refuse_new is not None:
            raise refuse_new
        if row is not None and known is not None:
            return known
        if row is None:
            # Of several requests that wait for this row, Postgres lets one match: the others check
            # the condition again, against the renewed lease.
            takeover = (
                update(IdempotencyKey)
                .where(
                    *_is(request),
                    IdempotencyKey.request_hash == request.request_hash,
                    IdempotencyKey.status == IdempotencyStatus.IN_PROGRESS,
                    IdempotencyKey.locked_until <= func.now(),
                )
                .values(locked_until=func.now() + LEASE)
                .returning(IdempotencyKey.locked_until, IdempotencyKey.reservation_id)
            )
            row = (await session.execute(takeover)).one_or_none()
        if row is None:
            return await _stored_outcome(session, request)
    assert row.locked_until is not None
    return Lease(request, row.locked_until, row.reservation_id)


async def find_outcome(session: AsyncSession, request: IdempotentRequest) -> Outcome | None:
    """The stored answer, if there is one, without claiming the key."""
    completed = select(IdempotencyKey.key).where(
        *_is(request), IdempotencyKey.status == IdempotencyStatus.COMPLETED
    )
    async with session.begin():
        if await session.scalar(completed) is None:
            return None
        return await _stored_outcome(session, request)


async def complete_lease(
    session: AsyncSession,
    lease: Lease,
    success_code: int,
    operation: Callable[[], Awaitable[BaseModel]],
) -> Outcome:
    """Inside the caller's open transaction: make the state change and store its answer.

    Raises REQUEST_IN_PROGRESS, before `operation` runs, if another request has taken over. A lease
    that ran out without a takeover is still ours. The row lock keeps it so until the commit, and
    taking it first follows the lock order (key -> reservation -> inventory -> sale)."""
    owned = await session.scalar(
        select(IdempotencyKey.key).where(*_owned(lease)).with_for_update(key_share=True)
    )
    if owned is None:
        raise _in_progress()
    return await _run_and_store(session, lease.request, success_code, operation)


async def abandon_lease(session: AsyncSession, lease: Lease) -> None:
    """In its own transaction, after an error that is not a final answer: lets the client try again
    at once instead of when the lease runs out. Does nothing if another request has taken over."""
    async with session.begin():
        await session.execute(delete(IdempotencyKey).where(*_owned(lease)))


async def expire_lease(session: AsyncSession, lease: Lease) -> None:
    """Like `abandon_lease`, but keeps the key with its reservation id. For work that may have
    happened although it failed, such as a call to Redis that timed out: the next attempt must
    continue that reservation, not make a second one."""
    async with session.begin():
        await session.execute(
            update(IdempotencyKey).where(*_owned(lease)).values(locked_until=func.now())
        )


async def delete_old_keys(session: AsyncSession, older_than: timedelta, limit: int) -> int:
    """Inside the caller's transaction: delete up to `limit` keys; return how many. Never deletes a
    live lease, and skips rows that are in use."""
    primary_key = (IdempotencyKey.tenant_id, IdempotencyKey.customer_id, IdempotencyKey.key)
    old = (
        select(*primary_key)
        .where(
            IdempotencyKey.created_at < func.now() - older_than,
            or_(
                IdempotencyKey.status == IdempotencyStatus.COMPLETED,
                IdempotencyKey.locked_until <= func.now(),
            ),
        )
        .order_by(IdempotencyKey.created_at)
        .limit(limit)
        .with_for_update(skip_locked=True)
        .cte("old")
    )
    deleted = await session.execute(
        delete(IdempotencyKey)
        .where(tuple_(*primary_key).in_(select(old)))
        .returning(IdempotencyKey.key)
        .execution_options(synchronize_session=False)
    )
    return len(deleted.all())


async def _run_and_store(
    session: AsyncSession,
    request: IdempotentRequest,
    success_code: int,
    operation: Callable[[], Awaitable[BaseModel]],
) -> Outcome:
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
    seconds_left = func.extract("epoch", IdempotencyKey.locked_until - func.now())
    row = (
        await session.execute(
            select(
                IdempotencyKey.request_hash,
                IdempotencyKey.status,
                IdempotencyKey.response_code,
                IdempotencyKey.response_body,
                seconds_left.label("seconds_left"),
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
    if row is None:
        raise _in_progress()
    if row.status != IdempotencyStatus.COMPLETED:
        raise _in_progress(math.ceil(row.seconds_left))
    return Outcome(row.response_code, row.response_body, replayed=True)


def _in_progress(retry_after_s: int = 1) -> AppError:
    return AppError(
        code="REQUEST_IN_PROGRESS",
        status=409,
        title="Request in progress",
        detail="A request with this key is still being processed; try again shortly.",
        extensions={"retryable": True},
        headers={"Retry-After": str(max(1, retry_after_s))},
    )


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


def _owned(lease: Lease) -> tuple[Any, ...]:
    return (
        *_is(lease.request),
        IdempotencyKey.status == IdempotencyStatus.IN_PROGRESS,
        IdempotencyKey.locked_until == lease.locked_until,
    )
