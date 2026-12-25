"""What the rest of the app knows about a payment provider.

A provider only translates: our order into its API call, and its webhook into a `PaymentEvent`. It
never decides what an event means for an order; that is `app/services/payments/webhooks.py`.
"""

import asyncio
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Annotated, Any, Protocol

import httpx
from pydantic import BaseModel, Field, StrictInt, TypeAdapter, ValidationError

ATTEMPTS = 2
# Never needed here, so never stored. `card` contains the card holder's name.
PERSONAL_FIELDS = frozenset({"email", "contact", "vpa", "card", "upi", "notes"})


class PaymentProviderError(Exception):
    """No usable answer (down, slow, refused). Creating the order again later is safe."""


class InvalidSignature(Exception):
    """The webhook was not sent by the provider, or was changed on the way."""


class InvalidWebhook(Exception):
    """Correctly signed, but not in the documented format."""


class EventKind(StrEnum):
    CAPTURED = "CAPTURED"
    FAILED = "FAILED"


@dataclass(frozen=True, slots=True)
class PaymentEvent:
    """What the provider claims. Nothing in it is trusted before it is compared with our order."""

    event_id: str
    kind: EventKind
    payment_id: str
    provider_order_id: str
    amount_paise: int
    currency: str
    payload: dict[str, Any]


class PaymentProvider(Protocol):
    @property
    def name(self) -> str:
        """Also the last part of its webhook URL."""
        ...

    @property
    def public_key(self) -> str | None:
        """Identifies us in the provider's browser checkout. Not a secret."""
        return None

    async def create_order(self, order_id: uuid.UUID, amount_paise: int, currency: str) -> str:
        """Return the provider's order id. The same `order_id` always gives the same provider order,
        so this is safe to repeat. Raises PaymentProviderError."""
        ...

    async def captured_payments(self, provider_order_id: str) -> list[PaymentEvent]:
        """Ask whether an order was paid, for when its webhook does not come. The answer is a claim
        like a webhook and is handled by the same code. Raises PaymentProviderError."""
        ...

    def parse_webhook(self, headers: Mapping[str, str], body: bytes) -> PaymentEvent | None:
        """Verify the signature over the raw bytes, then parse. None for events we do not use.
        Raises InvalidSignature or InvalidWebhook."""
        ...

    async def aclose(self) -> None: ...


# What the `payments` table can hold. Anything else is not a payment we could record.
PaymentId = Annotated[str, Field(min_length=1, max_length=100)]
Paise = Annotated[StrictInt, Field(ge=0, lt=2**63)]
Currency = Annotated[str, Field(min_length=3, max_length=3)]
EventId = Annotated[str, Field(min_length=1, max_length=255)]


class ProviderOrder(BaseModel):
    id: PaymentId
    amount: Paise
    currency: Currency
    receipt: str | None


class ProviderPayment(BaseModel):
    id: PaymentId
    order_id: str | None  # null for payments made without an order
    amount: Paise
    currency: Currency
    status: str = ""


class HttpProvider(PaymentProvider):
    """Calls with a timeout and one retry. All attempts together must stay far below the
    idempotency lease (30 s), or another request takes over while we wait."""

    def __init__(self, client: httpx.AsyncClient, timeout_s: float) -> None:
        self._client = client
        self._timeout_s = timeout_s

    async def _send(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        problem = ""
        for _ in range(ATTEMPTS):
            try:
                # httpx's own timeouts are per read; this one limits the whole call.
                async with asyncio.timeout(self._timeout_s):
                    response = await self._client.request(method, path, **kwargs)
            except (httpx.HTTPError, TimeoutError) as exc:
                problem = type(exc).__name__
                continue
            if response.status_code != 429 and response.status_code < 500:
                return response
            problem = f"HTTP {response.status_code}"
        raise PaymentProviderError(f"{self.name}: {problem} after {ATTEMPTS} attempts")

    def _order_id(
        self, response: httpx.Response, order_id: uuid.UUID, amount_paise: int, currency: str
    ) -> str:
        """The id from a create-order answer, if it is about exactly the order we asked for."""
        if response.status_code not in (200, 201):
            raise PaymentProviderError(f"{self.name}: HTTP {response.status_code}")
        try:
            order = ProviderOrder.model_validate_json(response.content)
        except ValidationError as exc:
            raise PaymentProviderError(f"{self.name}: unexpected answer") from exc
        if (order.receipt, order.amount, order.currency) != (str(order_id), amount_paise, currency):
            raise PaymentProviderError(f"{self.name}: answered with a different order")
        return order.id

    def _captured(self, items: Any, provider_order_id: str) -> list[PaymentEvent]:
        """Of the payments of one order, those whose money we have. One that was refunded since is
        not among them."""
        try:
            payments = TypeAdapter(list[ProviderPayment]).validate_python(items)
        except ValidationError as exc:
            raise PaymentProviderError(f"{self.name}: unexpected answer") from exc
        if any(payment.order_id != provider_order_id for payment in payments):
            raise PaymentProviderError(f"{self.name}: answered with a different order")
        return [
            PaymentEvent(
                # Always the same id for a payment, so asking twice is like a repeated webhook.
                event_id=f"asked:{payment.id}",
                kind=EventKind.CAPTURED,
                payment_id=payment.id,
                provider_order_id=provider_order_id,
                amount_paise=payment.amount,
                currency=payment.currency,
                payload={"asked": without_personal_data(item)},
            )
            for payment, item in zip(payments, items, strict=True)
            if payment.status == "captured"
        ]

    def _json(self, response: httpx.Response) -> Any:
        if response.status_code != 200:
            raise PaymentProviderError(f"{self.name}: HTTP {response.status_code}")
        try:
            return response.json()
        except ValueError as exc:
            raise PaymentProviderError(f"{self.name}: unexpected answer") from exc

    async def aclose(self) -> None:
        await self._client.aclose()


def without_personal_data(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: without_personal_data(v) for k, v in value.items() if k not in PERSONAL_FIELDS}
    if isinstance(value, list):
        return [without_personal_data(item) for item in value]
    return value
