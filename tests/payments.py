"""Payment providers for tests. Mocking the provider is fine; Postgres and Redis are always real."""

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager

import httpx
from pydantic import SecretStr

from app.config import Settings
from app.main import create_app
from app.services.payments.base import PaymentEvent, PaymentProvider, PaymentProviderError
from app.services.payments.mock import MockProvider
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
        raise NotImplementedError

    async def aclose(self) -> None:
        pass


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
