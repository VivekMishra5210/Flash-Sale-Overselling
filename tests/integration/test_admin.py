import uuid

import pytest
from httpx import AsyncClient

from app.config import Settings
from tests.conftest import ADMIN_TOKEN, ClientFactory, SaleFactory
from tests.integration.test_reservations import reserve

ADMIN = {"X-Admin-Token": ADMIN_TOKEN}


@pytest.mark.parametrize("headers", [{}, {"X-Admin-Token": "wrong"}])
async def test_admin_requires_token(
    client: AsyncClient, make_sale: SaleFactory, headers: dict[str, str]
) -> None:
    sale_id = await make_sale()
    for response in (
        await client.get(f"/admin/sales/{sale_id}/invariants", headers=headers),
        await client.post(f"/admin/sales/{sale_id}/reset", headers=headers),
    ):
        assert response.status_code == 401
        assert response.json()["code"] == "INVALID_ADMIN_TOKEN"


async def test_admin_routes_absent_without_configured_token(
    settings: Settings, client_factory: ClientFactory
) -> None:
    async with client_factory(settings.model_copy(update={"admin_token": None})) as client:
        response = await client.get(f"/admin/sales/{uuid.uuid4()}/invariants", headers=ADMIN)
    assert response.status_code == 404
    assert response.json()["code"] == "NOT_FOUND"  # no such route, not SALE_NOT_FOUND


async def test_reset_restores_stock(client: AsyncClient, make_sale: SaleFactory) -> None:
    sale_id = await make_sale(units=1)
    first = await reserve(client, sale_id, "a", key="k")
    assert first.status_code == 201

    assert (await client.post(f"/admin/sales/{sale_id}/reset", headers=ADMIN)).status_code == 204

    report = (await client.get(f"/admin/sales/{sale_id}/invariants", headers=ADMIN)).json()
    assert report["ok"] is True
    assert report["snapshot"]["reservations"] == 0
    assert report["snapshot"]["available"] == 1
    # The old key is forgotten too; replaying it would name a reservation that is gone.
    again = await reserve(client, sale_id, "a", key="k")
    assert again.status_code == 201
    assert again.json()["id"] != first.json()["id"]


async def test_unknown_sale(client: AsyncClient) -> None:
    missing = uuid.uuid4()
    for response in (
        await client.get(f"/admin/sales/{missing}/invariants", headers=ADMIN),
        await client.post(f"/admin/sales/{missing}/reset", headers=ADMIN),
    ):
        assert response.status_code == 404
        assert response.json()["code"] == "SALE_NOT_FOUND"


async def test_invariants_report_runtime_and_unchecked_items(
    settings: Settings, client_factory: ClientFactory, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    custom = settings.model_copy(update={"db_pool_size": 3, "naive_race_delay_ms": 7})
    async with client_factory(custom) as client:
        body = (await client.get(f"/admin/sales/{sale_id}/invariants", headers=ADMIN)).json()
    assert body["runtime"] == {
        "strategy": "naive",
        "db_pool_size": 3,
        "naive_race_delay_ms": 7,
        "conflicts": None,
        "retries": None,
        "resumed_payments": None,
    }
    # Checks that do not exist yet must never be shown as passing.
    assert [c["id"] for c in body["checks"]] == [f"I{n}" for n in range(1, 8)]
