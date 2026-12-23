"""The lease mode, called directly. Checkout, which uses it, has its own tests.

The work done under a lease is a real reservation, so a request that finishes when it should not
would show up as a second reservation and a changed counter.
"""

import asyncio
import uuid
from datetime import timedelta

import pytest
from sqlalchemy import func, select, update

from app.core.errors import AppError, Rejection
from app.db.models import IdempotencyKey, ReservationStatus, Sale
from app.schemas.reservations import ReservationResponse
from app.services.idempotency import (
    IdempotentRequest,
    Lease,
    Outcome,
    abandon_lease,
    acquire_lease,
    complete_lease,
)
from app.strategies.atomic import AtomicStrategy
from app.strategies.base import Reserved
from tests.concurrency.helpers import (
    Sessions,
    attempt,
    command_for,
    report_for,
    wait_until_blocked,
)
from tests.conftest import SaleFactory


@pytest.fixture
async def request_(sessionmaker: Sessions, make_sale: SaleFactory) -> IdempotentRequest:
    sale_id = await make_sale(units=10, per_customer_limit=5)
    async with sessionmaker() as session:
        tenant_id = (
            await session.execute(select(Sale.tenant_id).where(Sale.id == sale_id))
        ).scalar_one()
    return IdempotentRequest(tenant_id, "a", "k", sale_id, "hash")


async def acquire(sessions: Sessions, request: IdempotentRequest) -> Lease | Outcome:
    async with sessions() as session:
        return await acquire_lease(session, request)


async def acquired(sessions: Sessions, request: IdempotentRequest) -> Lease:
    lease = await acquire(sessions, request)
    assert isinstance(lease, Lease)
    return lease


async def try_acquire(sessions: Sessions, request: IdempotentRequest) -> str:
    """ "LEASE", "ANSWER" or the error code."""
    try:
        result = await acquire(sessions, request)
    except AppError as exc:
        return exc.code
    return "LEASE" if isinstance(result, Lease) else "ANSWER"


async def finish(
    sessions: Sessions, lease: Lease, pause: asyncio.Event | None = None
) -> dict[str, object]:
    """The final transaction: reserve a unit and store the answer. `pause` stops it between the
    ownership check and the first change, where a takeover would do the most damage."""
    command = await command_for(sessions, lease.request.sale_id, lease.request.customer_id)
    async with sessions() as session, session.begin():

        async def reserve() -> ReservationResponse:
            if pause is not None:
                await pause.wait()
            assert await AtomicStrategy().reserve(session, command) == Reserved()
            return ReservationResponse(
                id=command.reservation_id,
                sale_id=command.sale_id,
                customer_id=command.customer_id,
                quantity=command.quantity,
                status=ReservationStatus.HELD,
                expires_at=command.expires_at,
            )

        outcome = await complete_lease(session, lease, 201, reserve)
    return outcome.body


async def run_out(sessions: Sessions, request: IdempotentRequest) -> None:
    async with sessions() as session, session.begin():
        await session.execute(
            update(IdempotencyKey)
            .where(IdempotencyKey.sale_id == request.sale_id)
            .values(locked_until=func.now() - timedelta(seconds=1))
        )


async def taken_over(sessions: Sessions, request: IdempotentRequest) -> tuple[Lease, Lease]:
    """(the lease of the slow first owner, the lease of the request that took over).

    Waits for a real, short lease instead of editing the row: what the first owner remembers must
    be exactly what the database had."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("app.services.idempotency.LEASE", timedelta(milliseconds=50))
        slow = await acquired(sessions, request)
    await asyncio.sleep(0.06)
    return slow, await acquired(sessions, request)


async def assert_one_reservation(sessions: Sessions, request: IdempotentRequest) -> None:
    report = await report_for(sessions, request.sale_id)
    assert report.ok, report.checks
    assert (report.snapshot.reservations, report.snapshot.available) == (1, 9)


async def test_live_lease_blocks_duplicates_until_the_answer_is_stored(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    lease = await acquired(sessionmaker, request_)
    with pytest.raises(AppError) as caught:
        await acquire(sessionmaker, request_)
    assert caught.value.code == "REQUEST_IN_PROGRESS"
    assert caught.value.extensions == {"retryable": True}
    assert caught.value.headers is not None
    assert 25 <= int(caught.value.headers["Retry-After"]) <= 30

    answer = await finish(sessionmaker, lease)
    assert await acquire(sessionmaker, request_) == Outcome(201, answer, replayed=True)
    await assert_one_reservation(sessionmaker, request_)


async def test_only_one_request_takes_over_an_expired_lease(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    await acquired(sessionmaker, request_)
    await run_out(sessionmaker, request_)
    async with sessionmaker() as gate, gate.begin():
        await gate.execute(
            select(IdempotencyKey)
            .where(IdempotencyKey.sale_id == request_.sale_id)
            .with_for_update()
        )
        duplicates = [asyncio.create_task(try_acquire(sessionmaker, request_)) for _ in range(5)]
        await wait_until_blocked(sessionmaker, 5)
    outcomes = await asyncio.gather(*duplicates)
    assert sorted(outcomes) == ["LEASE"] + ["REQUEST_IN_PROGRESS"] * 4


@pytest.mark.parametrize("new_owner_finishes_first", [True, False])
async def test_late_finisher_changes_nothing(
    sessionmaker: Sessions, request_: IdempotentRequest, new_owner_finishes_first: bool
) -> None:
    slow, new = await taken_over(sessionmaker, request_)
    answer = await finish(sessionmaker, new) if new_owner_finishes_first else None
    with pytest.raises(AppError) as caught:
        await finish(sessionmaker, slow)
    assert caught.value.code == "REQUEST_IN_PROGRESS"
    if answer is None:
        answer = await finish(sessionmaker, new)

    assert await acquire(sessionmaker, request_) == Outcome(201, answer, replayed=True)
    await assert_one_reservation(sessionmaker, request_)


async def test_late_owner_cannot_abandon_the_new_owners_lease(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    slow, new = await taken_over(sessionmaker, request_)
    async with sessionmaker() as session:
        await abandon_lease(session, slow)
    assert await try_acquire(sessionmaker, request_) == "REQUEST_IN_PROGRESS"
    await finish(sessionmaker, new)
    await assert_one_reservation(sessionmaker, request_)


async def test_no_takeover_once_the_owner_is_finishing(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    """The lease runs out, but its owner is already in the final transaction. Without a row lock a
    duplicate could take over and finish as well."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("app.services.idempotency.LEASE", timedelta(milliseconds=50))
        lease = await acquired(sessionmaker, request_)
    await asyncio.sleep(0.06)  # nobody took over, so the owner may still finish
    go_on = asyncio.Event()
    owner = asyncio.create_task(finish(sessionmaker, lease, pause=go_on))
    async with asyncio.timeout(5):
        while True:  # until the owner has locked the key
            async with sessionmaker() as session, session.begin():
                free = await session.scalar(
                    select(IdempotencyKey.key)
                    .where(IdempotencyKey.sale_id == request_.sale_id)
                    .with_for_update(skip_locked=True)
                )
            if free is None:
                break
            await asyncio.sleep(0.01)
    duplicate = asyncio.create_task(try_acquire(sessionmaker, request_))
    await wait_until_blocked(sessionmaker)
    go_on.set()
    await owner
    assert await duplicate == "ANSWER"
    await assert_one_reservation(sessionmaker, request_)


async def test_failed_work_can_be_retried_at_once(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    lease = await acquired(sessionmaker, request_)

    async def provider_is_down() -> ReservationResponse:
        raise RuntimeError("provider is down")

    async with sessionmaker() as session:
        with pytest.raises(RuntimeError):
            async with session.begin():
                await complete_lease(session, lease, 201, provider_is_down)
        await abandon_lease(session, lease)
    await finish(sessionmaker, await acquired(sessionmaker, request_))
    await assert_one_reservation(sessionmaker, request_)


async def test_final_rejection_is_stored(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    lease = await acquired(sessionmaker, request_)

    async def too_late() -> ReservationResponse:
        raise Rejection(code="HOLD_EXPIRED", status=410, title="Hold expired")

    async with sessionmaker() as session, session.begin():
        await complete_lease(session, lease, 201, too_late)
    replay = await acquire(sessionmaker, request_)
    assert isinstance(replay, Outcome)
    with pytest.raises(Rejection) as caught:
        replay.raise_if_rejected()
    assert (caught.value.status, caught.value.code) == (410, "HOLD_EXPIRED")


async def test_expired_lease_is_not_given_to_a_different_request(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    await acquired(sessionmaker, request_)
    await run_out(sessionmaker, request_)
    other = IdempotentRequest(request_.tenant_id, "a", "k", request_.sale_id, "other hash")
    assert await try_acquire(sessionmaker, other) == "IDEMPOTENCY_KEY_REUSED"


async def test_reserve_refuses_a_key_that_is_leased_to_another_request(
    sessionmaker: Sessions, request_: IdempotentRequest
) -> None:
    """The two modes share one table, so they must understand each other's rows."""
    await acquired(sessionmaker, request_)
    strategy = AtomicStrategy()
    outcome = await attempt(sessionmaker, strategy, request_.sale_id, "a", key="k")
    assert outcome == "IDEMPOTENCY_KEY_REUSED"
    assert await attempt(sessionmaker, strategy, request_.sale_id, "a", key=str(uuid.uuid4())) == (
        "RESERVED"
    )
