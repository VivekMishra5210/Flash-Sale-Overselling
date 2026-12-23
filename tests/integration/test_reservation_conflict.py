import asyncio

from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.core.errors import PROBLEM_JSON
from app.db.models import Inventory
from tests.concurrency.helpers import wait_until_blocked
from tests.conftest import ADMIN_TOKEN, ClientFactory, SaleFactory


async def test_conflict_is_a_retryable_problem(
    settings: Settings,
    client_factory: ClientFactory,
    make_sale: SaleFactory,
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sale_id = await make_sale()
    url = f"/v1/sales/{sale_id}/reservations"
    buyer = {"X-Customer-Id": "a", "Idempotency-Key": "k"}
    optimistic = settings.model_copy(
        update={"inventory_strategy": "optimistic", "optimistic_max_attempts": 1}
    )
    async with client_factory(optimistic) as client:
        # Another writer changes the version while the buyer's only attempt is waiting.
        async with sessionmaker() as session, session.begin():
            await session.execute(
                update(Inventory)
                .where(Inventory.sale_id == sale_id)
                .values(version=Inventory.version + 1)
            )
            request = asyncio.create_task(client.post(url, json={}, headers=buyer))
            await wait_until_blocked(sessionmaker)
        response = await request

        assert response.status_code == 409
        assert response.headers["content-type"] == PROBLEM_JSON
        assert response.json()["code"] == "RESERVATION_CONFLICT"
        assert response.json()["retryable"] is True

        report = await client.get(
            f"/admin/sales/{sale_id}/invariants", headers={"X-Admin-Token": ADMIN_TOKEN}
        )
        assert report.json()["runtime"]["conflicts"] == 1
        assert report.json()["runtime"]["retries"] == 0

        # Taking the advice works, with the same key: a conflict is not a stored answer.
        assert (await client.post(url, json={}, headers=buyer)).status_code == 201
