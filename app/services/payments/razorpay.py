"""Razorpay, in test mode for this project. Where each fact comes from:

- order creation, minimum 100 paise: https://razorpay.com/docs/api/orders/create/
- `unique_receipt`, search by receipt: https://razorpay.com/docs/api/error-handling/
- payments of an order: https://razorpay.com/docs/api/orders/fetch-payments/
- signature header, event id header, retries: https://razorpay.com/docs/webhooks/
- events and payloads: https://razorpay.com/docs/webhooks/payments/
- the signature is a hex digest of the raw body: `verify_webhook_signature` in the official SDK,
  https://github.com/razorpay/razorpay-python/blob/master/razorpay/utility/utility.py

Automated tests never call it: they replace the transport and sign webhooks locally.
"""

import json
import uuid
from collections.abc import Mapping
from urllib.parse import quote

import httpx
from pydantic import BaseModel, TypeAdapter, ValidationError

from app.core.security import hmac_sha256_hex, tokens_match
from app.services.payments.base import (
    EventId,
    EventKind,
    HttpProvider,
    InvalidSignature,
    InvalidWebhook,
    PaymentEvent,
    PaymentProviderError,
    ProviderOrder,
    ProviderPayment,
    without_personal_data,
)

API_URL = "https://api.razorpay.com"
SIGNATURE_HEADER = "X-Razorpay-Signature"
EVENT_ID_HEADER = "x-razorpay-event-id"
KINDS = {"payment.captured": EventKind.CAPTURED, "payment.failed": EventKind.FAILED}


class _Event(BaseModel):
    event: str


class _Payment(BaseModel):
    entity: ProviderPayment


class _Payload(BaseModel):
    payment: _Payment


class _PaymentWebhook(BaseModel):
    payload: _Payload


class _Orders(BaseModel):
    items: list[ProviderOrder]


class RazorpayProvider(HttpProvider):
    name = "razorpay"

    def __init__(
        self,
        client: httpx.AsyncClient,
        timeout_s: float,
        *,
        key_id: str,
        key_secret: str,
        webhook_secret: str,
    ) -> None:
        super().__init__(client, timeout_s)
        self._key_id = key_id
        self._auth = httpx.BasicAuth(key_id, key_secret)
        self._webhook_secret = webhook_secret

    @property
    def public_key(self) -> str:
        return self._key_id

    async def create_order(self, order_id: uuid.UUID, amount_paise: int, currency: str) -> str:
        response = await self._send(
            "POST",
            "/v1/orders",
            auth=self._auth,
            json={
                "amount": amount_paise,
                "currency": currency,
                "receipt": str(order_id),  # 36 characters; 40 are allowed
                # A repeated create returns the same order. In Razorpay's guides, but not in its
                # API reference; to be confirmed in the manual run.
                "unique_receipt": True,
            },
        )
        if response.status_code == 400:
            # Perhaps the order exists already, from an attempt whose answer was lost.
            found = await self._find_order(order_id, amount_paise, currency)
            if found is not None:
                return found
        return self._order_id(response, order_id, amount_paise, currency)

    async def _find_order(
        self, order_id: uuid.UUID, amount_paise: int, currency: str
    ) -> str | None:
        response = await self._send(
            "GET", "/v1/orders", auth=self._auth, params={"receipt": str(order_id)}
        )
        if response.status_code != 200:
            return None
        try:
            orders = _Orders.model_validate_json(response.content).items
        except ValidationError as exc:
            raise PaymentProviderError(f"{self.name}: unexpected answer") from exc
        wanted = (str(order_id), amount_paise, currency)
        for order in orders:
            if (order.receipt, order.amount, order.currency) == wanted:
                return order.id
        return None

    async def captured_payments(self, provider_order_id: str) -> list[PaymentEvent]:
        path = f"/v1/orders/{quote(provider_order_id, safe='')}/payments"
        answer = self._json(await self._send("GET", path, auth=self._auth))
        items = answer.get("items") if isinstance(answer, dict) else None
        return self._captured(items, provider_order_id)

    def parse_webhook(self, headers: Mapping[str, str], body: bytes) -> PaymentEvent | None:
        if not self._webhook_secret:  # a worker's provider; anyone could sign with an empty secret
            raise InvalidSignature
        expected = hmac_sha256_hex(self._webhook_secret, body)
        if not tokens_match(headers.get(SIGNATURE_HEADER, ""), expected):
            raise InvalidSignature
        try:
            # Other events have other payloads, so look at the name first.
            kind = KINDS.get(_Event.model_validate_json(body).event)
            if kind is None:
                return None
            payment = _PaymentWebhook.model_validate_json(body).payload.payment.entity
            event_id = TypeAdapter(EventId).validate_python(headers.get(EVENT_ID_HEADER))
        except ValidationError as exc:
            raise InvalidWebhook(f"{exc.error_count()} invalid field(s)") from exc
        if payment.order_id is None:
            return None  # not from our checkout, which always creates an order first
        return PaymentEvent(
            event_id=event_id,
            kind=kind,
            payment_id=payment.id,
            provider_order_id=payment.order_id,
            amount_paise=payment.amount,
            currency=payment.currency,
            payload=without_personal_data(json.loads(body)),
        )
