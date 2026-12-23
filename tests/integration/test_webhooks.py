"""Every claim a webhook can make, against every state the order can be in."""

import uuid
from collections.abc import AsyncIterator

import pytest
from httpx import AsyncClient
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.db.models import Order, Payment, ProcessedWebhook, Sale, SaleStatus
from tests.concurrency.helpers import make_overdue
from tests.conftest import ClientFactory, SaleFactory
from tests.integration.test_checkout import checkout, held
from tests.integration.test_reservations import assert_invariants, assert_problem, reserve
from tests.payments import FakeProvider, OrderState, order_state, send_webhook

Sessions = async_sessionmaker[AsyncSession]
CONFIRMED = OrderState("PAID", "CONFIRMED", ["CAPTURED"], ["order.confirmed"], [])


@pytest.fixture
async def shop(client_factory: ClientFactory, settings: Settings) -> AsyncIterator[AsyncClient]:
    atomic = settings.model_copy(update={"inventory_strategy": "atomic"})
    async with client_factory(atomic, FakeProvider()) as client:
        yield client


async def ordered(shop: AsyncClient, sale_id: uuid.UUID) -> str:
    """Reserve and check out; the provider's order id."""
    response = await checkout(shop, await held(shop, sale_id))
    assert response.status_code == 201, response.text
    return str(response.json()["provider_order_id"])


def refunded(reason: str, reservation: str = "EXPIRED") -> OrderState:
    return OrderState(
        "REFUND_REQUIRED", reservation, ["REFUND_REQUIRED"], ["refund.required"], [reason]
    )


async def test_captured_payment_confirms_the_order_once(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    order = await ordered(shop, sale_id)
    assert await send_webhook(shop, order, payment_id="p1", event_id="e1") == 204
    assert await order_state(sessionmaker, order) == CONFIRMED
    # The same event again; then the same payment as a new event, which a copied webhook could be.
    assert await send_webhook(shop, order, payment_id="p1", event_id="e1") == 204
    assert await send_webhook(shop, order, payment_id="p1", event_id="e2") == 204
    assert await order_state(sessionmaker, order) == CONFIRMED
    await assert_invariants(shop, sale_id, reservations=1)
    async with sessionmaker() as session:
        stored = await session.scalar(
            select(Payment.raw_payload).where(Payment.provider_payment_id == "p1")
        )
    assert stored is not None
    assert "email" not in stored["payment"]


async def test_failed_attempt_leaves_everything_open_for_a_retry(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    order = await ordered(shop, sale_id)
    assert await send_webhook(shop, order, "failed", payment_id="p2") == 204
    waiting = OrderState("PENDING_PAYMENT", "HELD", ["FAILED"], [], [])
    assert await order_state(sessionmaker, order) == waiting
    # The same payment can still succeed (a wrong PIN, then the right one)...
    assert await send_webhook(shop, order, payment_id="p2") == 204
    assert await order_state(sessionmaker, order) == CONFIRMED
    # ...and a failure that arrives after it is old news.
    assert await send_webhook(shop, order, "failed", payment_id="p2") == 204
    assert await order_state(sessionmaker, order) == CONFIRMED
    await assert_invariants(shop, sale_id, reservations=1)


async def test_repeated_event_does_not_touch_the_payment(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    order = await ordered(shop, await make_sale())
    changed = []
    for _ in range(2):
        assert await send_webhook(shop, order, "failed", payment_id="p4", event_id="e4") == 204
        async with sessionmaker() as session:
            changed.append(
                await session.scalar(
                    select(Payment.updated_at).where(Payment.provider_payment_id == "p4")
                )
            )
    assert changed[0] == changed[1]


async def test_second_captured_payment_is_refunded(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale()
    order = await ordered(shop, sale_id)
    for _ in range(2):
        assert await send_webhook(shop, order) == 204
    assert await order_state(sessionmaker, order) == OrderState(
        "PAID",
        "CONFIRMED",
        ["CAPTURED", "REFUND_REQUIRED"],
        ["order.confirmed", "refund.required"],
        ["order_already_settled"],
    )
    await assert_invariants(shop, sale_id, reservations=1)


@pytest.mark.parametrize(("amount", "currency"), [(99, "INR"), (101, "INR"), (100, "USD")])
async def test_mismatch_is_never_confirmed(
    shop: AsyncClient,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    amount: int,
    currency: str,
) -> None:
    sale_id = await make_sale()
    reservation_id = await held(shop, sale_id)
    order = (await checkout(shop, reservation_id)).json()["provider_order_id"]
    assert await send_webhook(shop, order, amount=amount, currency=currency) == 204
    mismatch = refunded("amount_or_currency_mismatch", reservation="HELD")
    assert await order_state(sessionmaker, order) == mismatch
    async with sessionmaker() as session:  # what was really taken, for the refund
        payment = (
            await session.execute(
                select(Payment.amount_paise, Payment.currency)
                .join(Order, Order.id == Payment.order_id)
                .where(Order.provider_order_id == order)
            )
        ).one()
    assert tuple(payment) == (amount, currency)
    assert_problem(await checkout(shop, reservation_id), 409, "ORDER_NOT_PAYABLE")
    await assert_invariants(shop, sale_id, reservations=1)


async def test_late_payment_gets_free_units(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1)
    order = await ordered(shop, sale_id)
    await make_overdue(sessionmaker, sale_id=sale_id)
    assert await send_webhook(shop, order) == 204
    assert await order_state(sessionmaker, order) == CONFIRMED
    await assert_invariants(shop, sale_id, reservations=2)  # the expired one and the new one


async def test_late_payment_for_units_someone_else_took(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1)
    order = await ordered(shop, sale_id)
    await shop.delete(
        f"/v1/reservations/{await reservation_of(sessionmaker, order)}",
        headers={"X-Customer-Id": "alice"},
    )
    assert (await reserve(shop, sale_id, "bob")).status_code == 201
    assert await send_webhook(shop, order) == 204
    assert await order_state(sessionmaker, order) == refunded("sold_out", "RELEASED")
    await assert_invariants(shop, sale_id, reservations=2)


async def test_late_payment_respects_the_customer_limit(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=5, per_customer_limit=1)
    order = await ordered(shop, sale_id)
    await make_overdue(sessionmaker, sale_id=sale_id)
    assert (await reserve(shop, sale_id)).status_code == 201  # alice again, with a new hold
    assert await send_webhook(shop, order) == 204
    assert await order_state(sessionmaker, order) == refunded("customer_limit_reached")
    await assert_invariants(shop, sale_id, reservations=2)


@pytest.mark.parametrize("change", [{"status": SaleStatus.ENDED}, {"ends_at": func.now()}])
async def test_late_payment_after_the_sale(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory, change: dict[str, object]
) -> None:
    """Also when the scheduler has not marked the sale as ENDED yet."""
    sale_id = await make_sale(units=5)
    order = await ordered(shop, sale_id)
    await make_overdue(sessionmaker, sale_id=sale_id)
    async with sessionmaker() as session, session.begin():
        await session.execute(update(Sale).where(Sale.id == sale_id).values(**change))
    assert await send_webhook(shop, order) == 204
    assert await order_state(sessionmaker, order) == refunded("sale_over", "HELD")
    await assert_invariants(shop, sale_id, reservations=1)


async def test_unknown_order_and_foreign_payment_are_not_accepted(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    assert await send_webhook(shop, "order_unknown", event_id="e-unknown") == 404
    sale_id = await make_sale(per_customer_limit=2)
    first, second = [await ordered(shop, sale_id) for _ in range(2)]
    assert await send_webhook(shop, first, payment_id="p3") == 204
    assert await send_webhook(shop, second, payment_id="p3", event_id="e-foreign") == 409
    assert (await order_state(sessionmaker, second)).order == "PENDING_PAYMENT"
    async with sessionmaker() as session:  # not marked as handled, so a repeat is looked at again
        assert not await session.scalar(
            select(func.count()).where(ProcessedWebhook.event_id.in_(["e-unknown", "e-foreign"]))
        )


async def test_only_authentic_webhooks_of_the_configured_provider(
    shop: AsyncClient, sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    order = await ordered(shop, await make_sale())
    assert await send_webhook(shop, order, secret="wrong") == 401
    assert await send_webhook(shop, order, provider="razorpay") == 404
    assert await send_webhook(shop, order, currency="RUPEES") == 400
    assert await send_webhook(shop, order, "authorized") == 204  # not used, so ignored
    untouched = OrderState("PENDING_PAYMENT", "HELD", [], [], [])
    assert await order_state(sessionmaker, order) == untouched


async def reservation_of(sessions: Sessions, provider_order_id: str) -> uuid.UUID:
    async with sessions() as session:
        return (
            await session.execute(
                select(Order.reservation_id).where(Order.provider_order_id == provider_order_id)
            )
        ).scalar_one()
