"""Holds through the HTTP API: release, expiry, SOLD_OUT <-> LIVE. Nothing here needs the worker to
have run, except getting the stock back."""

import uuid
from datetime import datetime, timedelta

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings, StrategyName
from app.db.models import Reservation, ReservationStatus, Sale, SaleStatus
from app.strategies.factory import create_strategy
from tests.concurrency.helpers import (
    expire,
    make_overdue,
    report_for,
    returns_per_hold,
    sale_status,
)
from tests.conftest import ClientFactory, SaleFactory
from tests.integration.test_reservations import assert_invariants, assert_problem, reserve

Sessions = async_sessionmaker[AsyncSession]


async def delete(client: AsyncClient, reservation_id: str, customer: str = "alice") -> int:
    response = await client.delete(
        f"/v1/reservations/{reservation_id}", headers={"X-Customer-Id": customer}
    )
    return response.status_code


@pytest.mark.parametrize("strategy", ["naive", "local_lock", "pessimistic", "atomic", "optimistic"])
@pytest.mark.parametrize("way", ["release", "expire"])
async def test_stock_returns_and_someone_else_can_buy_it(
    settings: Settings,
    client_factory: ClientFactory,
    make_sale: SaleFactory,
    sessionmaker: Sessions,
    strategy: StrategyName,
    way: str,
    redis: Redis,
) -> None:
    sale_id = await make_sale(units=1)
    chosen = settings.model_copy(update={"inventory_strategy": strategy})
    async with client_factory(chosen) as client:
        created = await reserve(client, sale_id, "alice")
        assert created.status_code == 201
        assert await sale_status(sessionmaker, sale_id) == SaleStatus.SOLD_OUT
        assert_problem(await reserve(client, sale_id, "bob"), 409, "SOLD_OUT")

        if way == "release":
            assert await delete(client, created.json()["id"]) == 204
        else:
            await make_overdue(sessionmaker, sale_id=sale_id)
            assert await expire(sessionmaker, create_strategy(chosen, redis), sale_id) == 1

        assert await sale_status(sessionmaker, sale_id) == SaleStatus.LIVE
        assert (await reserve(client, sale_id, "bob")).status_code == 201
        await assert_invariants(client, sale_id, reservations=2)


async def test_release_is_repeatable_and_only_for_the_owner(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    sale_id = await make_sale(units=2)
    reservation_id = (await reserve(client, sale_id, "alice")).json()["id"]

    assert await delete(client, reservation_id, "mallory") == 404
    assert await delete(client, str(uuid.uuid4())) == 404
    assert [await delete(client, reservation_id) for _ in range(3)] == [204, 204, 204]
    assert await returns_per_hold(sessionmaker, sale_id) == {uuid.UUID(reservation_id): 1}
    await assert_invariants(client, sale_id, reservations=1)


async def test_confirmed_reservation_cannot_be_released(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    reservation_id = (await reserve(client, await make_sale())).json()["id"]
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Reservation)
            .where(Reservation.id == uuid.UUID(reservation_id))
            .values(status=ReservationStatus.CONFIRMED)
        )
    response = await client.delete(
        f"/v1/reservations/{reservation_id}", headers={"X-Customer-Id": "alice"}
    )
    assert_problem(response, 409, "RESERVATION_NOT_RELEASABLE")


async def test_overdue_hold_is_expired_before_the_worker_sees_it(
    client: AsyncClient,
    make_sale: SaleFactory,
    sessionmaker: Sessions,
    settings: Settings,
    redis: Redis,
) -> None:
    sale_id = await make_sale(units=5, per_customer_limit=1)
    first = (await reserve(client, sale_id)).json()["id"]
    assert_problem(await reserve(client, sale_id), 409, "CUSTOMER_LIMIT_REACHED")
    await make_overdue(sessionmaker, sale_id=sale_id)

    # The old hold no longer uses up the limit, and both holds together do not break I6.
    assert (await reserve(client, sale_id)).status_code == 201
    await assert_invariants(client, sale_id, reservations=2)
    # Releasing it is a no-op: only the worker returns the stock of an expired hold.
    assert await delete(client, first) == 204
    report = await report_for(sessionmaker, sale_id)
    assert (report.snapshot.available, report.snapshot.held) == (3, 2)
    assert await expire(sessionmaker, create_strategy(settings, redis), sale_id) == 1
    report = await report_for(sessionmaker, sale_id)
    assert (report.snapshot.available, report.snapshot.held) == (4, 1)
    await assert_invariants(client, sale_id, reservations=2)


async def test_hold_never_outlives_its_sale(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    sale_id = await make_sale(ends_in_s=30)  # shorter than the 300s hold time
    body = (await reserve(client, sale_id)).json()
    async with sessionmaker() as session:
        ends_at = await session.scalar(select(Sale.ends_at).where(Sale.id == sale_id))
    assert datetime.fromisoformat(body["expires_at"]) == ends_at


async def test_sold_out_sale_that_is_over_reports_not_live(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    """The time window decides, even if the scheduler has not set ENDED yet."""
    sale_id = await make_sale(status=SaleStatus.SOLD_OUT)
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale)
            .where(Sale.id == sale_id)
            .values(
                starts_at=func.now() - timedelta(hours=1), ends_at=func.now() - timedelta(seconds=1)
            )
        )
    assert_problem(await reserve(client, sale_id), 409, "SALE_NOT_LIVE")


async def test_reset_gives_the_ledger_a_new_opening_balance(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    sale_id = await make_sale(units=3)
    await reserve(client, sale_id, "a")
    released = (await reserve(client, sale_id, "b")).json()["id"]
    await delete(client, released, "b")
    response = await client.post(
        f"/admin/sales/{sale_id}/reset", headers={"X-Admin-Token": "test-admin-token"}
    )
    assert response.status_code == 204
    report = await report_for(sessionmaker, sale_id)
    assert report.ok, report.checks
    s = report.snapshot
    assert (s.ledger_available, s.ledger_held, s.ledger_sold, s.reservations) == (3, 0, 0, 0)
