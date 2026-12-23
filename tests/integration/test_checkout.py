import uuid

from httpx import AsyncClient, Response
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db.models import Product, Reservation, ReservationStatus, Sale
from app.services.idempotency import REPLAYED_HEADER
from mock_payment.main import MockSettings
from tests.concurrency.helpers import make_overdue
from tests.conftest import ADMIN_TOKEN, ClientFactory, SaleFactory
from tests.integration.test_reservations import assert_invariants, assert_problem, reserve
from tests.payments import FakeProvider, shop_and_provider

Sessions = async_sessionmaker[AsyncSession]


async def checkout(
    client: AsyncClient, reservation_id: str, customer: str = "alice", key: str | None = None
) -> Response:
    return await client.post(
        f"/v1/reservations/{reservation_id}/checkout",
        headers={"X-Customer-Id": customer, "Idempotency-Key": key or str(uuid.uuid4())},
    )


async def held(client: AsyncClient, sale_id: uuid.UUID, quantity: int = 1) -> str:
    response = await reserve(client, sale_id, quantity=quantity)
    assert response.status_code == 201, response.text
    return str(response.json()["id"])


async def test_checkout_opens_one_order_with_the_provider(
    settings: Settings, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(per_customer_limit=3)
    async with shop_and_provider(settings, MockSettings()) as (shop, provider):
        reservation_id = await held(shop, sale_id, quantity=3)
        first = await checkout(shop, reservation_id, key="k")
        assert first.status_code == 201, first.text
        order = first.json()
        assert order["reservation_id"] == reservation_id
        assert (order["amount_paise"], order["currency"]) == (300, "INR")  # 3 x 100 paise
        assert (order["status"], order["provider"]) == ("PENDING_PAYMENT", "mock")

        replay = await checkout(shop, reservation_id, key="k")
        assert (replay.status_code, replay.json()) == (201, order)
        assert replay.headers[REPLAYED_HEADER] == "true"
        again = await checkout(shop, reservation_id)  # another key, such as another browser tab
        assert (again.status_code, again.json()) == (201, order)
        assert REPLAYED_HEADER not in again.headers
        assert (await provider.get("/stats")).json()["orders"] == 1

        mine = await shop.get(f"/v1/orders/{order['id']}", headers={"X-Customer-Id": "alice"})
        assert mine.json()["status"] == "PENDING_PAYMENT"
        other = await shop.get(f"/v1/orders/{order['id']}", headers={"X-Customer-Id": "bob"})
        assert_problem(other, 404, "ORDER_NOT_FOUND")
        await assert_invariants(shop, sale_id, reservations=1)

        headers = {"X-Admin-Token": ADMIN_TOKEN}
        assert (
            await shop.post(f"/admin/sales/{sale_id}/reset", headers=headers)
        ).status_code == 204
        await assert_invariants(shop, sale_id, reservations=0)


async def test_provider_failure_is_not_final(
    client_factory: ClientFactory, settings: Settings, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    provider = FakeProvider()
    async with client_factory(settings, provider) as client:
        reservation_id = await held(client, sale_id)
        provider.failing = True
        failed = await checkout(client, reservation_id, key="k")
        assert_problem(failed, 503, "PAYMENT_PROVIDER_UNAVAILABLE")
        assert failed.headers["Retry-After"] == "1"
        provider.failing = False
        assert (await checkout(client, reservation_id, key="k")).status_code == 201  # same key
        assert len(set(provider.receipts)) == 1  # one order of ours, asked for twice
        assert len(provider.receipts) == 2
        await assert_invariants(client, sale_id, reservations=1)


async def test_only_a_live_hold_of_the_buyer_can_be_paid(
    client_factory: ClientFactory,
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
) -> None:
    provider = FakeProvider()
    async with client_factory(settings, provider) as client:
        assert_problem(await checkout(client, str(uuid.uuid4())), 404, "RESERVATION_NOT_FOUND")

        released = await held(client, await make_sale())
        assert_problem(await checkout(client, released, "bob"), 404, "RESERVATION_NOT_FOUND")
        await client.delete(f"/v1/reservations/{released}", headers={"X-Customer-Id": "alice"})
        assert_problem(await checkout(client, released), 410, "HOLD_RELEASED")

        sale_id = await make_sale()
        overdue = await held(client, sale_id)
        await make_overdue(sessionmaker, sale_id=sale_id)
        for _ in range(2):  # final, so the second one is a replay
            answer = await checkout(client, overdue, key="k")
            assert_problem(answer, 410, "HOLD_EXPIRED")
        assert answer.headers[REPLAYED_HEADER] == "true"

        paid = await held(client, await make_sale())
        async with sessionmaker() as session, session.begin():
            await session.execute(
                update(Reservation)
                .where(Reservation.id == uuid.UUID(paid))
                .values(status=ReservationStatus.CONFIRMED)
            )
        assert_problem(await checkout(client, paid), 409, "ALREADY_PAID")

        cheap_sale = await make_sale()
        async with sessionmaker() as session, session.begin():
            product_id = select(Sale.product_id).where(Sale.id == cheap_sale).scalar_subquery()
            await session.execute(
                update(Product).where(Product.id == product_id).values(price_paise=99)
            )
        assert_problem(
            await checkout(client, await held(client, cheap_sale)), 422, "AMOUNT_TOO_SMALL"
        )
    assert provider.receipts == []


async def test_checkout_needs_a_key(client: AsyncClient) -> None:
    response = await client.post(
        f"/v1/reservations/{uuid.uuid4()}/checkout", headers={"X-Customer-Id": "alice"}
    )
    assert_problem(response, 422, "VALIDATION_ERROR")


async def test_provider_that_does_not_answer_gives_503(
    client_factory: ClientFactory, settings: Settings, make_sale: SaleFactory
) -> None:
    """The real client, with nothing listening at the address."""
    dead = settings.model_copy(update={"mock_payment_url": "http://127.0.0.1:1"})
    async with client_factory(dead) as client:
        reservation_id = await held(client, await make_sale())
        assert_problem(await checkout(client, reservation_id), 503, "PAYMENT_PROVIDER_UNAVAILABLE")
