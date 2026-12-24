"""What can happen to a checkout while it waits for the provider."""

import asyncio
import uuid
from datetime import timedelta

from sqlalchemy import func, select, text, update

from app.core.errors import AppError
from app.db.models import IdempotencyKey, Order
from app.schemas.orders import CheckoutResponse
from app.services.checkout import start_checkout
from app.strategies.atomic import AtomicStrategy
from tests.concurrency.helpers import Sessions, hold, make_overdue, report_for
from tests.conftest import SaleFactory
from tests.payments import FakeProvider


async def pay(
    sessions: Sessions, provider: FakeProvider, reservation_id: uuid.UUID, key: str
) -> CheckoutResponse | str:
    async with sessions() as session:
        try:
            started = await start_checkout(
                session,
                AtomicStrategy(),
                provider,
                reservation_id=reservation_id,
                customer_id="a",
                idempotency_key=key,
            )
        except AppError as exc:
            return exc.code
    return started.checkout


async def orders(sessions: Sessions, sale_id: uuid.UUID) -> list[str | None]:
    async with sessions() as session:
        return list(
            await session.scalars(select(Order.provider_order_id).where(Order.sale_id == sale_id))
        )


async def test_no_transaction_is_open_during_the_provider_call(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    hold_id = await hold(sessionmaker, AtomicStrategy(), await make_sale(), "a")
    provider = FakeProvider()
    seen: list[int] = []

    async def count_transactions() -> None:
        async with sessionmaker() as session:
            seen.append(
                await session.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
                        "AND datname = current_database() AND xact_start IS NOT NULL "
                        "AND backend_type = 'client backend'"
                    )
                )
            )

    provider.during = count_transactions
    assert isinstance(await pay(sessionmaker, provider, hold_id, "k"), CheckoutResponse)
    assert seen == [0]


async def test_overlapping_checkouts_of_one_hold_share_one_order(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    hold_id = await hold(sessionmaker, AtomicStrategy(), sale_id, "a")
    provider = FakeProvider()
    everyone_waits = asyncio.Barrier(5)
    provider.during = everyone_waits.wait  # five different keys, all inside the call at once
    async with asyncio.timeout(10):
        answers = await asyncio.gather(
            *(pay(sessionmaker, provider, hold_id, f"k{n}") for n in range(5))
        )
    assert all(isinstance(answer, CheckoutResponse) for answer in answers), answers
    assert all(answer == answers[0] for answer in answers)
    assert len(await orders(sessionmaker, sale_id)) == 1
    assert (await report_for(sessionmaker, sale_id)).ok


async def test_same_key_during_the_call_is_told_to_wait(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    hold_id = await hold(sessionmaker, AtomicStrategy(), await make_sale(), "a")
    provider = FakeProvider()
    second: list[CheckoutResponse | str] = []

    async def repeat() -> None:
        second.append(await pay(sessionmaker, provider, hold_id, "k"))

    provider.during = repeat
    first = await pay(sessionmaker, provider, hold_id, "k")
    assert second == ["REQUEST_IN_PROGRESS"]
    assert await pay(sessionmaker, provider, hold_id, "k") == first
    assert len(provider.receipts) == 1


async def test_takeover_reuses_the_order(sessionmaker: Sessions, make_sale: SaleFactory) -> None:
    """The first request is stuck in the provider call until its lease has run out."""
    sale_id = await make_sale()
    hold_id = await hold(sessionmaker, AtomicStrategy(), sale_id, "a")
    provider = FakeProvider()
    takeover: list[CheckoutResponse | str] = []

    async def lease_runs_out() -> None:
        provider.during = None
        async with sessionmaker() as session, session.begin():
            await session.execute(
                update(IdempotencyKey)
                .where(IdempotencyKey.sale_id == sale_id, IdempotencyKey.key == "k")
                .values(locked_until=func.now() - timedelta(seconds=1))
            )
        takeover.append(await pay(sessionmaker, provider, hold_id, "k"))

    provider.during = lease_runs_out
    assert await pay(sessionmaker, provider, hold_id, "k") == "REQUEST_IN_PROGRESS"
    assert isinstance(takeover[0], CheckoutResponse)
    assert len(provider.receipts) == 2
    assert len(set(provider.receipts)) == 1
    assert await orders(sessionmaker, sale_id) == [takeover[0].provider_order_id]
    assert await pay(sessionmaker, provider, hold_id, "k") == takeover[0]


async def test_hold_that_ends_during_the_call_cannot_be_paid(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    hold_id = await hold(sessionmaker, AtomicStrategy(), sale_id, "a")
    provider = FakeProvider()
    provider.during = lambda: make_overdue(sessionmaker, sale_id=sale_id)
    assert await pay(sessionmaker, provider, hold_id, "k") == "HOLD_EXPIRED"
    # Known all the same, so that a payment for it could be traced to our order.
    assert await orders(sessionmaker, sale_id) == [f"order_{provider.receipts[0].hex}"]
