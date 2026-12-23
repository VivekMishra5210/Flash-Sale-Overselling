"""Idempotency-Key through the HTTP API: what is replayed, and what is not."""

import uuid
from datetime import timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import IdempotencyKey, Sale, SaleStatus
from app.services.invariants import CheckStatus
from tests.concurrency.helpers import report_for, statuses
from tests.conftest import SaleFactory
from tests.integration.test_reservations import assert_invariants, assert_problem, reserve

Sessions = async_sessionmaker[AsyncSession]
REPLAYED = "idempotency-replayed"


async def set_sale(sessions: Sessions, sale_id: uuid.UUID, **values: object) -> None:
    async with sessions() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id == sale_id).values(**values))


async def release(client: AsyncClient, reservation_id: str, customer: str = "alice") -> None:
    response = await client.delete(
        f"/v1/reservations/{reservation_id}", headers={"X-Customer-Id": customer}
    )
    assert response.status_code == 204


async def test_repeating_a_request_replays_the_answer(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    sale_id = await make_sale(per_customer_limit=5)
    first = await reserve(client, sale_id, key="k")
    assert first.status_code == 201
    assert REPLAYED not in first.headers

    # Neither the release nor the end of the sale changes what this request was told.
    await release(client, first.json()["id"])
    await set_sale(
        sessionmaker, sale_id, status=SaleStatus.ENDED, ends_at=func.now() - timedelta(seconds=1)
    )
    again = await reserve(client, sale_id, key="k")
    assert (again.status_code, again.text) == (201, first.text)
    assert again.headers[REPLAYED] == "true"
    assert_problem(await reserve(client, sale_id, key="new"), 409, "SALE_NOT_LIVE")
    await assert_invariants(client, sale_id, reservations=1)


async def test_leaving_out_a_default_is_the_same_request(
    client: AsyncClient, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(per_customer_limit=5)
    first = await reserve(client, sale_id, quantity=1, key="k")
    again = await client.post(
        f"/v1/sales/{sale_id}/reservations",
        content=b" { } ",
        headers={
            "X-Customer-Id": "alice",
            "Idempotency-Key": "k",
            "Content-Type": "application/json",
        },
    )
    assert (again.status_code, again.json()) == (201, first.json())


async def test_sold_out_is_replayed_even_after_stock_returned(
    client: AsyncClient, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1)
    bobs_hold = (await reserve(client, sale_id, "bob")).json()["id"]
    first = await reserve(client, sale_id, key="k")
    assert_problem(first, 409, "SOLD_OUT")
    assert REPLAYED not in first.headers
    await release(client, bobs_hold, "bob")

    again = await reserve(client, sale_id, key="k")
    assert_problem(again, 409, "SOLD_OUT")
    assert again.headers[REPLAYED] == "true"
    # Everything is repeated except the id of the request itself, which finds the log line.
    assert again.json()["request_id"] == again.headers["x-request-id"]
    assert {**first.json(), "request_id": None} == {**again.json(), "request_id": None}

    assert (await reserve(client, sale_id, key="new")).status_code == 201
    await assert_invariants(client, sale_id, reservations=2)


async def test_customer_limit_is_replayed(client: AsyncClient, make_sale: SaleFactory) -> None:
    sale_id = await make_sale(per_customer_limit=1)
    hold = (await reserve(client, sale_id)).json()["id"]
    assert_problem(await reserve(client, sale_id, key="k"), 409, "CUSTOMER_LIMIT_REACHED")
    await release(client, hold)
    assert_problem(await reserve(client, sale_id, key="k"), 409, "CUSTOMER_LIMIT_REACHED")
    await assert_invariants(client, sale_id, reservations=1)


async def test_not_live_is_not_stored(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    """A buyer who was a second early can retry with the same key."""
    sale_id = await make_sale(status=SaleStatus.WARMING)
    assert_problem(await reserve(client, sale_id, key="k"), 409, "SALE_NOT_LIVE")
    async with sessionmaker() as session:
        assert not await session.scalar(
            select(func.count()).where(IdempotencyKey.sale_id == sale_id)
        )
    await set_sale(sessionmaker, sale_id, status=SaleStatus.LIVE)
    response = await reserve(client, sale_id, key="k")
    assert response.status_code == 201
    assert REPLAYED not in response.headers


@pytest.mark.parametrize("first_quantity", [1, 5], ids=["after-success", "after-rejection"])
async def test_reusing_a_key_for_another_body_is_refused(
    client: AsyncClient, make_sale: SaleFactory, first_quantity: int
) -> None:
    sale_id = await make_sale(per_customer_limit=4)
    await reserve(client, sale_id, quantity=first_quantity, key="k")
    refused = await reserve(client, sale_id, quantity=2, key="k")
    assert_problem(refused, 422, "IDEMPOTENCY_KEY_REUSED")
    assert REPLAYED not in refused.headers
    await assert_invariants(client, sale_id, reservations=1 if first_quantity == 1 else 0)


async def test_one_key_on_two_sales_of_a_tenant_is_refused(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    sale_id, other = await make_sale(), await make_sale()
    async with sessionmaker() as session:
        tenant_id = await session.scalar(select(Sale.tenant_id).where(Sale.id == sale_id))
    await set_sale(sessionmaker, other, tenant_id=tenant_id)
    assert (await reserve(client, sale_id, key="k")).status_code == 201
    assert_problem(await reserve(client, other, key="k"), 422, "IDEMPOTENCY_KEY_REUSED")


async def test_customers_and_tenants_do_not_share_keys(
    client: AsyncClient, make_sale: SaleFactory
) -> None:
    sale_id, other_tenants_sale = await make_sale(), await make_sale()
    answers = [
        await reserve(client, sale_id, "alice", key="k"),
        await reserve(client, sale_id, "bob", key="k"),
        await reserve(client, other_tenants_sale, "alice", key="k"),
    ]
    assert [answer.status_code for answer in answers] == [201, 201, 201]
    assert len({answer.json()["id"] for answer in answers}) == 3
    await assert_invariants(client, sale_id, reservations=2)


@pytest.mark.parametrize("damage", ["shared", "missing"])
async def test_i7_reports_stored_answers_without_their_own_reservation(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions, damage: str
) -> None:
    sale_id = await make_sale(per_customer_limit=5)
    first = (await reserve(client, sale_id, key="k1")).json()
    await reserve(client, sale_id, key="k2")
    assert statuses(await report_for(sessionmaker, sale_id))["I7"] is CheckStatus.PASS

    named = first["id"] if damage == "shared" else str(uuid.uuid4())
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(IdempotencyKey)
            .where(IdempotencyKey.sale_id == sale_id, IdempotencyKey.key == "k2")
            .values(response_body={**first, "id": named})
        )
    report = await report_for(sessionmaker, sale_id)
    assert statuses(report)["I7"] is CheckStatus.FAIL
    assert not report.ok
