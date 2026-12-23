"""Payment providers for tests. Mocking the provider is fine; Postgres and Redis are always real."""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from pydantic import SecretStr
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import Resources
from app.config import Settings
from app.core.security import hmac_sha256_hex
from app.db.models import Order, OutboxEvent, Payment, Reservation
from app.main import create_app
from app.services.payments.base import (
    EventKind,
    PaymentEvent,
    PaymentProvider,
    PaymentProviderError,
)
from app.services.payments.mock import MockProvider
from app.strategies.base import InventoryStrategy
from mock_payment.main import MockSettings, create_mock_app

WEBHOOK_SECRET = "test-webhook-secret"


class FakeProvider(PaymentProvider):
    """Records its calls. `during` runs inside each call: the moment no transaction protects."""

    name = "mock"

    def __init__(self) -> None:
        self.receipts: list[uuid.UUID] = []
        self.failing = False
        self.during: Callable[[], Awaitable[object]] | None = None

    async def create_order(self, order_id: uuid.UUID, amount_paise: int, currency: str) -> str:
        self.receipts.append(order_id)
        if self.during is not None:
            await self.during()
        if self.failing:
            raise PaymentProviderError("down")
        return f"order_{order_id.hex}"  # same receipt, same order

    def parse_webhook(self, headers: Mapping[str, str], body: bytes) -> PaymentEvent | None:
        return MockProvider(httpx.AsyncClient(), 5, WEBHOOK_SECRET).parse_webhook(headers, body)

    async def aclose(self) -> None:
        pass


async def send_webhook(
    client: httpx.AsyncClient,
    provider_order_id: str,
    kind: str = "captured",
    *,
    payment_id: str = "",
    event_id: str = "",
    amount: int = 100,
    currency: str = "INR",
    secret: str = WEBHOOK_SECRET,
    provider: str = "mock",
) -> int:
    """Signed like the mock's, about a new payment unless one is given. Returns the status."""
    payment = {
        "id": payment_id or f"pay_{uuid.uuid4().hex}",
        "order_id": provider_order_id,
        "amount": amount,
        "currency": currency,
        "email": "buyer@example.com",
    }
    body = json.dumps({"event": f"payment.{kind}", "payment": payment}).encode()
    headers = {
        "Content-Type": "application/json",
        "X-Mock-Event-Id": event_id or f"evt_{uuid.uuid4().hex}",
        "X-Mock-Signature": hmac_sha256_hex(secret, body),
    }
    response = await client.post(f"/v1/webhooks/payments/{provider}", content=body, headers=headers)
    return response.status_code


def captured(provider_order_id: str, payment_id: str = "", event_id: str = "") -> PaymentEvent:
    """For tests that call the service directly."""
    return PaymentEvent(
        event_id=event_id or f"evt_{uuid.uuid4().hex}",
        kind=EventKind.CAPTURED,
        payment_id=payment_id or f"pay_{uuid.uuid4().hex}",
        provider_order_id=provider_order_id,
        amount_paise=100,
        currency="INR",
        payload={},
    )


@dataclass(frozen=True)
class OrderState:
    order: str
    reservation: str
    payments: list[str]  # statuses, sorted
    events: list[str]  # outbox, in order
    reasons: list[str]  # of the refunds


async def order_state(
    sessions: async_sessionmaker[AsyncSession], provider_order_id: str
) -> OrderState:
    async with sessions() as session:
        order_id, status, reservation = (
            await session.execute(
                select(Order.id, Order.status, Reservation.status)
                .join(Reservation, Reservation.id == Order.reservation_id)
                .where(Order.provider_order_id == provider_order_id)
            )
        ).one()
        payments = await session.scalars(select(Payment.status).where(Payment.order_id == order_id))
        events = (
            await session.execute(
                select(OutboxEvent.event_type, OutboxEvent.payload)
                .where(OutboxEvent.aggregate_id == order_id)
                .order_by(OutboxEvent.id)
            )
        ).all()
    return OrderState(
        status,
        reservation,
        sorted(payments),
        [event.event_type for event in events],
        [event.payload["reason"] for event in events if "reason" in event.payload],
    )


@asynccontextmanager
async def shop_and_provider(
    settings: Settings, mock_settings: MockSettings
) -> AsyncIterator[tuple[httpx.AsyncClient, httpx.AsyncClient]]:
    """(shop, provider): the API and the mock service, calling each other in this process."""
    to_shop = httpx.ASGITransport(app=lambda *_: None)  # type: ignore[arg-type]
    mock = create_mock_app(
        mock_settings.model_copy(
            update={
                "webhook_url": "http://shop/v1/webhooks/payments/mock",
                "webhook_secret": SecretStr(WEBHOOK_SECRET),
            }
        ),
        httpx.AsyncClient(transport=to_shop, timeout=None),
    )
    client = httpx.AsyncClient(transport=httpx.ASGITransport(mock), base_url="http://provider")
    shop = create_app(settings, MockProvider(client, 5, WEBHOOK_SECRET))
    to_shop.app = shop
    async with (
        shop.router.lifespan_context(shop),
        mock.router.lifespan_context(mock),
        httpx.AsyncClient(transport=httpx.ASGITransport(shop), base_url="http://shop") as buyer,
        httpx.AsyncClient(transport=httpx.ASGITransport(mock), base_url="http://provider") as payer,
    ):
        yield buyer, payer


async def all_webhooks_delivered(provider: httpx.AsyncClient, timeout_s: float = 30) -> None:
    for _ in range(int(timeout_s / 0.02)):
        if not (await provider.get("/stats")).json()["pending_webhooks"]:
            return
        await asyncio.sleep(0.02)
    raise TimeoutError("webhooks still pending")


def strategy_of(shop: httpx.AsyncClient) -> InventoryStrategy:
    """The strategy object inside an API started by `shop_and_provider`."""
    transport = shop._transport
    assert isinstance(transport, httpx.ASGITransport)
    resources = transport.app.state.resources  # type: ignore[attr-defined]
    assert isinstance(resources, Resources)
    return resources.strategy
