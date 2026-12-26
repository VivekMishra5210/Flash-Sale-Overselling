import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.security import hash_api_key
from app.db.models import Sale, Tenant
from tests.concurrency.helpers import make_overdue, report_for
from tests.conftest import SaleFactory
from tests.integration.test_reservations import assert_problem, reserve

Sessions = async_sessionmaker[AsyncSession]


@dataclass(frozen=True)
class Merchant:
    tenant_id: uuid.UUID
    headers: dict[str, str]


async def new_merchant(sessions: Sessions) -> Merchant:
    tenant_id, key = uuid.uuid4(), f"fg_{uuid.uuid4().hex}"
    async with sessions() as session, session.begin():
        session.add(
            Tenant(id=tenant_id, name="m", api_key_hash=hash_api_key(key), rate_limit_per_sec=100)
        )
    return Merchant(tenant_id, {"X-API-Key": key})


@pytest.fixture
async def merchant(sessionmaker: Sessions) -> Merchant:
    return await new_merchant(sessionmaker)


async def create_product(client: AsyncClient, merchant: Merchant, sku: str = "SKU-1") -> str:
    response = await client.post(
        "/v1/products",
        json={"sku": sku, "name": "Sneaker", "price_paise": 499900},
        headers=merchant.headers,
    )
    assert response.status_code == 201, response.text
    return str(response.json()["id"])


def sale_body(product_id: str, starts_in_s: float = 3600, **changes: object) -> dict[str, object]:
    starts_at = datetime.now(UTC) + timedelta(seconds=starts_in_s)
    return {
        "product_id": product_id,
        "total_units": 10,
        "per_customer_limit": 2,
        "starts_at": starts_at.isoformat(),
        "ends_at": (starts_at + timedelta(hours=1)).isoformat(),
        **changes,
    }


async def test_product_round_trip(client: AsyncClient, merchant: Merchant) -> None:
    product_id = await create_product(client, merchant)
    response = await client.get(f"/v1/products/{product_id}", headers=merchant.headers)
    assert response.status_code == 200
    assert response.json() == {
        "id": product_id,
        "sku": "SKU-1",
        "name": "Sneaker",
        "price_paise": 499900,
    }


async def test_sku_is_unique_per_tenant(
    client: AsyncClient, merchant: Merchant, sessionmaker: Sessions
) -> None:
    await create_product(client, merchant)
    body = {"sku": "SKU-1", "name": "Other", "price_paise": 1}
    response = await client.post("/v1/products", json=body, headers=merchant.headers)
    assert_problem(response, 409, "SKU_ALREADY_EXISTS")
    await create_product(client, await new_merchant(sessionmaker))  # another tenant may use it


@pytest.mark.parametrize("price", [499.5, 499.0, "499", -1])
async def test_price_must_be_integer_paise(
    client: AsyncClient, merchant: Merchant, price: object
) -> None:
    body = {"sku": "s", "name": "n", "price_paise": price}
    response = await client.post("/v1/products", json=body, headers=merchant.headers)
    assert_problem(response, 422, "VALIDATION_ERROR")


@pytest.mark.parametrize(
    ("starts_in_s", "status"), [(3600, "SCHEDULED"), (40, "WARMING"), (12, "WARMING")]
)
async def test_create_sale_with_stock_and_opening_balance(
    client: AsyncClient,
    merchant: Merchant,
    sessionmaker: Sessions,
    starts_in_s: int,
    status: str,
) -> None:
    product_id = await create_product(client, merchant)
    response = await client.post(
        "/v1/sales", json=sale_body(product_id, starts_in_s), headers=merchant.headers
    )
    assert response.status_code == 201, response.text
    sale = response.json()
    assert (sale["status"], sale["hold_ttl_seconds"]) == (status, 300)

    read = await client.get(f"/v1/sales/{sale['id']}", headers=merchant.headers)
    assert read.json() == sale
    report = await report_for(sessionmaker, uuid.UUID(sale["id"]))
    assert report.ok, report.checks
    assert (report.snapshot.available, report.snapshot.ledger_available) == (10, 10)
    assert_problem(await reserve(client, uuid.UUID(sale["id"])), 409, "SALE_NOT_LIVE")


async def test_sale_rules(client: AsyncClient, merchant: Merchant) -> None:
    product_id = await create_product(client, merchant)
    ok = sale_body(product_id)
    for body, status, code in (
        (sale_body(product_id, starts_in_s=8), 422, "SALE_STARTS_TOO_SOON"),
        (sale_body(product_id, starts_in_s=-60), 422, "SALE_STARTS_TOO_SOON"),
        (sale_body(str(uuid.uuid4())), 404, "PRODUCT_NOT_FOUND"),
        (ok | {"waiting_room_enabled": True}, 422, "VALIDATION_ERROR"),  # how fast?
        (
            ok | {"waiting_room_enabled": True, "admit_rate_per_sec": 5},
            422,
            "WAITING_ROOM_UNAVAILABLE",  # this server has none
        ),
        (ok | {"ends_at": ok["starts_at"]}, 422, "VALIDATION_ERROR"),
        (ok | {"total_units": 0}, 422, "VALIDATION_ERROR"),
        (ok | {"starts_at": "2030-01-01T00:00:00"}, 422, "VALIDATION_ERROR"),  # no time zone
    ):
        response = await client.post("/v1/sales", json=body, headers=merchant.headers)
        assert_problem(response, status, code)


async def test_stats_count_an_overdue_hold_as_expired(
    client: AsyncClient, make_sale: SaleFactory, sessionmaker: Sessions
) -> None:
    merchant = await new_merchant(sessionmaker)
    sale_id = await make_sale(units=5)
    async with sessionmaker() as session, session.begin():
        sale = (await session.execute(select(Sale).where(Sale.id == sale_id))).scalar_one()
        tenant = (
            await session.execute(select(Tenant).where(Tenant.id == sale.tenant_id))
        ).scalar_one()
        key = f"fg_{uuid.uuid4().hex}"
        tenant.api_key_hash = hash_api_key(key)
    await reserve(client, sale_id, "a")
    await make_overdue(sessionmaker, sale_id=sale_id)
    await reserve(client, sale_id, "b")

    url = f"/v1/sales/{sale_id}/stats"
    stats = (await client.get(url, headers={"X-API-Key": key})).json()
    assert stats == {
        "sale_id": str(sale_id),
        "status": "LIVE",
        "total_units": 5,
        "available": 3,
        "held": 2,
        "sold": 0,
        "reservations": {"held": 1, "confirmed": 0, "released": 0, "expired": 1},
    }
    assert_problem(await client.get(url, headers=merchant.headers), 404, "SALE_NOT_FOUND")


async def test_another_tenants_resources_do_not_exist(
    client: AsyncClient, merchant: Merchant, sessionmaker: Sessions
) -> None:
    product_id = await create_product(client, merchant)
    sale = await client.post("/v1/sales", json=sale_body(product_id), headers=merchant.headers)
    other = (await new_merchant(sessionmaker)).headers

    for path, code in (
        (f"/v1/products/{product_id}", "PRODUCT_NOT_FOUND"),
        (f"/v1/sales/{sale.json()['id']}", "SALE_NOT_FOUND"),
        (f"/v1/sales/{sale.json()['id']}/stats", "SALE_NOT_FOUND"),
    ):
        assert_problem(await client.get(path, headers=other), 404, code)
    response = await client.post("/v1/sales", json=sale_body(product_id), headers=other)
    assert_problem(response, 404, "PRODUCT_NOT_FOUND")


@pytest.mark.parametrize("headers", [{}, {"X-API-Key": "fg_wrong"}])
async def test_api_key_is_required(client: AsyncClient, headers: dict[str, str]) -> None:
    missing = uuid.uuid4()
    for response in (
        await client.post("/v1/products", json={}, headers=headers),
        await client.get(f"/v1/products/{missing}", headers=headers),
        await client.post("/v1/sales", json={}, headers=headers),
        await client.get(f"/v1/sales/{missing}", headers=headers),
        await client.get(f"/v1/sales/{missing}/stats", headers=headers),
    ):
        assert_problem(response, 401, "INVALID_API_KEY")


async def test_only_the_hash_of_the_key_is_stored(
    merchant: Merchant, sessionmaker: Sessions
) -> None:
    async with sessionmaker() as session:
        stored = await session.scalar(
            select(Tenant.api_key_hash).where(Tenant.id == merchant.tenant_id)
        )
    key = merchant.headers["X-API-Key"]
    assert stored == hash_api_key(key)
    assert key not in stored
