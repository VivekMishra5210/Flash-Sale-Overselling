"""Client for our own `mock_payment` service."""

import json
import uuid
from collections.abc import Mapping
from urllib.parse import quote

import httpx
from pydantic import BaseModel, TypeAdapter, ValidationError

from app.core.security import hmac_sha256_hex, tokens_match
from app.services.payments.base import (
    Currency,
    EventId,
    EventKind,
    HttpProvider,
    InvalidSignature,
    InvalidWebhook,
    Paise,
    PaymentEvent,
    PaymentId,
    without_personal_data,
)

SIGNATURE_HEADER = "X-Mock-Signature"
EVENT_ID_HEADER = "X-Mock-Event-Id"
KINDS = {"payment.captured": EventKind.CAPTURED, "payment.failed": EventKind.FAILED}


class _Payment(BaseModel):
    id: PaymentId
    order_id: str | None  # null for payments made without an order
    amount: Paise
    currency: Currency


class _Webhook(BaseModel):
    event: str
    payment: _Payment


class MockProvider(HttpProvider):
    name = "mock"

    def __init__(self, client: httpx.AsyncClient, timeout_s: float, webhook_secret: str) -> None:
        super().__init__(client, timeout_s)
        self._webhook_secret = webhook_secret

    async def create_order(self, order_id: uuid.UUID, amount_paise: int, currency: str) -> str:
        response = await self._send(
            "POST",
            "/orders",
            json={"amount": amount_paise, "currency": currency, "receipt": str(order_id)},
        )
        return self._order_id(response, order_id, amount_paise, currency)

    async def captured_payments(self, provider_order_id: str) -> list[PaymentEvent]:
        response = await self._send("GET", f"/orders/{quote(provider_order_id, safe='')}/payments")
        return self._captured(self._json(response), provider_order_id)

    def parse_webhook(self, headers: Mapping[str, str], body: bytes) -> PaymentEvent | None:
        expected = hmac_sha256_hex(self._webhook_secret, body)
        if not tokens_match(headers.get(SIGNATURE_HEADER, ""), expected):
            raise InvalidSignature
        try:
            webhook = _Webhook.model_validate_json(body)
            event_id = TypeAdapter(EventId).validate_python(headers.get(EVENT_ID_HEADER))
        except ValidationError as exc:
            raise InvalidWebhook(f"{exc.error_count()} invalid field(s)") from exc
        kind = KINDS.get(webhook.event)
        if kind is None:
            return None
        if webhook.payment.order_id is None:
            return None  # not from our checkout, which always creates an order first
        return PaymentEvent(
            event_id=event_id,
            kind=kind,
            payment_id=webhook.payment.id,
            provider_order_id=webhook.payment.order_id,
            amount_paise=webhook.payment.amount,
            currency=webhook.payment.currency,
            payload=without_personal_data(json.loads(body)),
        )
