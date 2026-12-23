"""Duplicate requests that overlap: a client that timed out and sent the same request again.

The customer limit is higher than one request needs. With a limit of 1 it would stop the
duplicates by itself, and these tests would pass without any idempotency.
"""

import asyncio
import uuid

import pytest
from sqlalchemy import select, update

from app.db.models import Inventory
from app.schemas.reservations import ReservationResponse
from app.services.reservations import create_reservation
from app.strategies.base import InventoryStrategy
from app.strategies.naive import NaiveStrategy
from app.strategies.optimistic import OptimisticStrategy
from tests.concurrency.helpers import Sessions, attempt, report_for, wait_until_blocked
from tests.concurrency.strategies import ALL_CORRECT, StrategyBuilder
from tests.conftest import SaleFactory


async def reserve(
    sessions: Sessions, strategy: InventoryStrategy, sale_id: uuid.UUID, key: str
) -> tuple[ReservationResponse, bool]:
    async with sessions() as session:
        created = await create_reservation(
            session, strategy, sale_id=sale_id, customer_id="a", quantity=1, idempotency_key=key
        )
    return created.reservation, created.replayed


@pytest.mark.parametrize("build", [*ALL_CORRECT, pytest.param(NaiveStrategy, id="naive")])
async def test_overlapping_duplicates_create_one_reservation(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    sale_id = await make_sale(units=100, per_customer_limit=50)
    strategy = build()
    async with sessionmaker() as gate, gate.begin():
        # The first request stops at this row, already owning the key; the others wait for the key.
        await gate.execute(select(Inventory).where(Inventory.sale_id == sale_id).with_for_update())
        requests = [
            asyncio.create_task(reserve(sessionmaker, strategy, sale_id, "same-key"))
            for _ in range(15)
        ]
        # local_lock lets one request at a time reach Postgres; the rest wait in the process.
        await wait_until_blocked(sessionmaker, 1 if strategy.name == "local_lock" else 15)
    answers = await asyncio.gather(*requests)

    assert len({reservation.model_dump_json() for reservation, _ in answers}) == 1
    assert [replayed for _, replayed in answers].count(False) == 1
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert (report.snapshot.reservations, report.snapshot.available) == (1, 99)


async def test_waiting_duplicate_does_the_work_if_the_first_request_fails(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    """The first request ends in RESERVATION_CONFLICT, which is not stored."""
    sale_id = await make_sale(units=5, per_customer_limit=5)
    strategy = OptimisticStrategy(max_attempts=1, backoff_ms=0)
    async with sessionmaker() as other, other.begin():
        await other.execute(
            update(Inventory)
            .where(Inventory.sale_id == sale_id)
            .values(version=Inventory.version + 1)
        )
        requests = [
            asyncio.create_task(attempt(sessionmaker, strategy, sale_id, "a", key="k"))
            for _ in range(2)
        ]
        await wait_until_blocked(sessionmaker, 2)
    assert sorted(await asyncio.gather(*requests)) == ["RESERVATION_CONFLICT", "RESERVED"]
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.reservations == 1


@pytest.mark.parametrize("build", ALL_CORRECT)
async def test_mixed_retries_under_load(
    sessionmaker: Sessions, make_sale: SaleFactory, build: StrategyBuilder
) -> None:
    """Few units and a low limit, so stored rejections are committed among the purchases."""
    sale_id = await make_sale(units=12, per_customer_limit=2)
    strategy = build()
    # 10 customers with 3 different requests each, every request sent 3 times.
    sent = [(f"c{i % 10}", f"k{i // 10}") for i in range(30)] * 3
    outcomes = await asyncio.gather(
        *(attempt(sessionmaker, strategy, sale_id, customer, key=key) for customer, key in sent)
    )
    answers: dict[tuple[str, str], set[str]] = {}
    for request, outcome in zip(sent, outcomes, strict=True):
        # A conflict is not final, so another copy of the request may still succeed.
        if outcome != "RESERVATION_CONFLICT":
            answers.setdefault(request, set()).add(outcome)
    assert all(len(different) == 1 for different in answers.values())
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.reservations == list(answers.values()).count({"RESERVED"}) > 0
