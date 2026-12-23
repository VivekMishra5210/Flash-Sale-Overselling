import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient, Response

from app.core.errors import PROBLEM_JSON
from app.db.models import SaleStatus
from tests.conftest import ADMIN_TOKEN, SaleFactory


async def reserve(
    client: AsyncClient,
    sale_id: uuid.UUID,
    customer: str = "alice",
    quantity: int = 1,
    key: str | None = None,
) -> Response:
    """With a new idempotency key unless one is given."""
    return await client.post(
        f"/v1/sales/{sale_id}/reservations",
        json={"quantity": quantity},
        headers={"X-Customer-Id": customer, "Idempotency-Key": key or str(uuid.uuid4())},
    )


async def assert_invariants(client: AsyncClient, sale_id: uuid.UUID, *, reservations: int) -> None:
    response = await client.get(
        f"/admin/sales/{sale_id}/invariants", headers={"X-Admin-Token": ADMIN_TOKEN}
    )
    assert response.status_code == 200, response.text
    assert response.json()["ok"] is True
    assert response.json()["snapshot"]["reservations"] == reservations


def assert_problem(response: Response, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    assert response.headers["content-type"] == PROBLEM_JSON
    assert response.json()["code"] == code


async def test_reserve_creates_a_hold(client: AsyncClient, make_sale: SaleFactory) -> None:
    sale_id = await make_sale(units=10, per_customer_limit=2)
    response = await reserve(client, sale_id, quantity=2)

    assert response.status_code == 201, response.text
    body = response.json()
    assert body["sale_id"] == str(sale_id)
    assert (body["customer_id"], body["quantity"], body["status"]) == ("alice", 2, "HELD")
    remaining = datetime.fromisoformat(body["expires_at"]) - datetime.now(UTC)
    assert timedelta(seconds=290) < remaining <= timedelta(seconds=300)  # default hold TTL
    await assert_invariants(client, sale_id, reservations=1)


async def test_sold_out(client: AsyncClient, make_sale: SaleFactory) -> None:
    sale_id = await make_sale(units=1)
    assert (await reserve(client, sale_id, "alice")).status_code == 201
    assert_problem(await reserve(client, sale_id, "bob"), 409, "SOLD_OUT")
    await assert_invariants(client, sale_id, reservations=1)


async def test_customer_limit(client: AsyncClient, make_sale: SaleFactory) -> None:
    sale_id = await make_sale(units=10, per_customer_limit=2)
    assert_problem(await reserve(client, sale_id, quantity=3), 409, "CUSTOMER_LIMIT_REACHED")
    assert (await reserve(client, sale_id, quantity=2)).status_code == 201
    assert_problem(await reserve(client, sale_id), 409, "CUSTOMER_LIMIT_REACHED")
    assert (await reserve(client, sale_id, "bob")).status_code == 201  # others are unaffected
    await assert_invariants(client, sale_id, reservations=2)


async def test_unknown_sale(client: AsyncClient) -> None:
    assert_problem(await reserve(client, uuid.uuid4()), 404, "SALE_NOT_FOUND")


@pytest.mark.parametrize(
    ("status", "starts_in_s", "ends_in_s", "code"),
    [
        (SaleStatus.SCHEDULED, -60, 3600, "SALE_NOT_LIVE"),
        (SaleStatus.ENDED, -60, 3600, "SALE_NOT_LIVE"),
        (SaleStatus.LIVE, 60, 3600, "SALE_NOT_LIVE"),  # window not open yet
        (SaleStatus.LIVE, -60, -1, "SALE_NOT_LIVE"),  # window already over
        (SaleStatus.SOLD_OUT, -60, 3600, "SOLD_OUT"),
    ],
)
async def test_sale_not_accepting_reservations(
    client: AsyncClient,
    make_sale: SaleFactory,
    status: SaleStatus,
    starts_in_s: int,
    ends_in_s: int,
    code: str,
) -> None:
    sale_id = await make_sale(status=status, starts_in_s=starts_in_s, ends_in_s=ends_in_s)
    assert_problem(await reserve(client, sale_id), 409, code)
    await assert_invariants(client, sale_id, reservations=0)


@pytest.mark.parametrize(
    ("headers", "body"),
    [
        ({"Idempotency-Key": "k"}, {"quantity": 1}),
        ({"X-Customer-Id": "has spaces", "Idempotency-Key": "k"}, {"quantity": 1}),
        ({"X-Customer-Id": "alice"}, {"quantity": 1}),
        ({"X-Customer-Id": "alice", "Idempotency-Key": "has spaces"}, {"quantity": 1}),
        ({"X-Customer-Id": "alice", "Idempotency-Key": "k" * 256}, {"quantity": 1}),
        ({"X-Customer-Id": "alice", "Idempotency-Key": "k"}, {"quantity": 0}),
        ({"X-Customer-Id": "alice", "Idempotency-Key": "k"}, {"quantity": 1, "unknown": True}),
    ],
)
async def test_invalid_request(
    client: AsyncClient,
    make_sale: SaleFactory,
    headers: dict[str, str],
    body: dict[str, object],
) -> None:
    sale_id = await make_sale()
    response = await client.post(f"/v1/sales/{sale_id}/reservations", json=body, headers=headers)
    assert_problem(response, 422, "VALIDATION_ERROR")
    await assert_invariants(client, sale_id, reservations=0)
