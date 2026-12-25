"""The Razorpay provider against its documented formats. The network is replaced and webhooks are
signed here: Razorpay itself is never called."""

import base64
import hashlib
import hmac
import json
import uuid
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from app.config import Settings
from app.services.payments.base import (
    EventKind,
    InvalidSignature,
    InvalidWebhook,
    PaymentProviderError,
)
from app.services.payments.factory import create_provider
from app.services.payments.razorpay import API_URL, RazorpayProvider

SECRET = "webhook-secret"
ORDER_ID = uuid.uuid4()


def provider(handler: Any = None) -> RazorpayProvider:
    def unexpected(_: httpx.Request) -> httpx.Response:
        raise AssertionError("no call expected")

    client = httpx.AsyncClient(
        transport=httpx.MockTransport(handler or unexpected), base_url=API_URL
    )
    return RazorpayProvider(
        client, 5, key_id="rzp_test_id", key_secret="key-secret", webhook_secret=SECRET
    )


def order(**changes: Any) -> dict[str, Any]:
    """As in https://razorpay.com/docs/api/orders/create/"""
    return {
        "id": "order_EKwxwAgItmmXdp",
        "entity": "order",
        "amount": 5000,
        "amount_paid": 0,
        "currency": "INR",
        "receipt": str(ORDER_ID),
        "status": "created",
        "notes": [],
        "created_at": 1582628071,
    } | changes


def webhook(event: str = "payment.captured", **changes: Any) -> bytes:
    """As in https://razorpay.com/docs/webhooks/payments/, shortened."""
    entity = {
        "id": "pay_DESlfW9H8K9uqM",
        "entity": "payment",
        "amount": 100,
        "currency": "INR",
        "status": event.removeprefix("payment."),
        "order_id": "order_DESlLckIVRkHWj",
        "method": "netbanking",
        "bank": "HDFC",
        "vpa": "buyer@bank",
        "email": "buyer@example.com",
        "contact": "+910000000000",
        "notes": {"address": "x"},
        "acquirer_data": {"bank_transaction_id": "0125836177"},
        "created_at": 1567674599,
    } | changes
    return json.dumps(
        {
            "entity": "event",
            "account_id": "acc_BFQ7uQEaa7j2z7",
            "event": event,
            "contains": ["payment"],
            "payload": {"payment": {"entity": entity}},
            "created_at": 1567674606,
        }
    ).encode()


def signed(body: bytes, secret: str = SECRET) -> dict[str, str]:
    return {
        "X-Razorpay-Signature": hmac.new(secret.encode(), body, hashlib.sha256).hexdigest(),
        "x-razorpay-event-id": "evt_1",
    }


async def test_order_request_as_documented() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert (request.method, str(request.url)) == ("POST", f"{API_URL}/v1/orders")
        expected = base64.b64encode(b"rzp_test_id:key-secret").decode()
        assert request.headers["Authorization"] == f"Basic {expected}"
        body = json.loads(request.content)
        assert body == {
            "amount": 5000,
            "currency": "INR",
            "receipt": str(ORDER_ID),
            "unique_receipt": True,
        }
        assert len(body["receipt"]) <= 40
        return httpx.Response(200, json=order())

    assert await provider(handler).create_order(ORDER_ID, 5000, "INR") == "order_EKwxwAgItmmXdp"


async def test_refused_create_looks_for_the_existing_order() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(400, json={"error": {"code": "BAD_REQUEST_ERROR"}})
        assert dict(request.url.params) == {"receipt": str(ORDER_ID)}
        items = [order(id="order_other", amount=1), order(id="order_ours")]
        return httpx.Response(200, json={"entity": "collection", "count": 2, "items": items})

    assert await provider(handler).create_order(ORDER_ID, 5000, "INR") == "order_ours"


@pytest.mark.parametrize("status", [400, 401, 500])
async def test_failures_never_reveal_the_secret(status: int) -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"error": {"description": "key-secret"}})

    with pytest.raises(PaymentProviderError) as failure:
        await provider(handler).create_order(ORDER_ID, 5000, "INR")
    assert "key-secret" not in str(failure.value)
    assert str(status) in str(failure.value)


@pytest.mark.parametrize(
    ("name", "kind"),
    [("payment.captured", EventKind.CAPTURED), ("payment.failed", EventKind.FAILED)],
)
def test_documented_webhook_is_parsed_without_personal_data(name: str, kind: EventKind) -> None:
    body = webhook(name)
    # Header names are case-insensitive; the server's own type takes care of that.
    event = provider().parse_webhook(httpx.Headers(signed(body)), body)
    assert event is not None
    assert (event.event_id, event.kind, event.payment_id) == ("evt_1", kind, "pay_DESlfW9H8K9uqM")
    assert event.provider_order_id == "order_DESlLckIVRkHWj"
    assert (event.amount_paise, event.currency) == (100, "INR")
    stored = event.payload["payload"]["payment"]["entity"]
    assert not {"email", "contact", "vpa", "notes"} & stored.keys()
    assert stored["bank"] == "HDFC"


def test_signature_is_checked_on_the_raw_body() -> None:
    body = webhook()
    for headers, received in (
        (signed(body), body.replace(b'"amount": 100', b'"amount": 900')),
        (signed(body), json.dumps(json.loads(body), separators=(",", ":")).encode()),
        (signed(body, "key-secret"), body),  # the API secret is not the webhook secret
        (signed(body, ""), body),
        ({"x-razorpay-event-id": "evt_1"}, body),
    ):
        with pytest.raises(InvalidSignature):
            provider().parse_webhook(headers, received)


def test_events_that_are_not_about_our_orders_are_ignored() -> None:
    no_payment = json.dumps({"event": "payment.downtime.started", "payload": {}}).encode()
    for body in (webhook("payment.authorized"), webhook(order_id=None), no_payment):
        assert provider().parse_webhook(signed(body), body) is None


@pytest.mark.parametrize(
    "change", [{"amount": 1.5}, {"amount": "100"}, {"id": ""}, {"currency": 1}]
)
def test_unusable_payment_is_refused(change: dict[str, Any]) -> None:
    body = webhook(**change)
    with pytest.raises(InvalidWebhook):
        provider().parse_webhook(signed(body), body)


def razorpay_settings(**changes: Any) -> Settings:
    values: dict[str, Any] = {
        "environment": "test",
        "payment_provider": "razorpay",
        "razorpay_key_id": "rzp_test_id",
        "razorpay_key_secret": SecretStr("key-secret"),
        "razorpay_webhook_secret": SecretStr(SECRET),
    }
    return Settings(**(values | changes))


async def test_settings_build_the_provider_and_hide_the_secrets() -> None:
    settings = razorpay_settings()
    chosen = create_provider(settings)
    assert (chosen.name, chosen.public_key) == ("razorpay", "rzp_test_id")
    assert "key-secret" not in repr(settings)
    assert SECRET not in repr(settings)
    await chosen.aclose()


@pytest.mark.parametrize(
    "change",
    [
        {"razorpay_key_id": ""},
        {"razorpay_key_secret": SecretStr("")},
        {"razorpay_webhook_secret": SecretStr(" ")},
        {"razorpay_key_id": "rzp_live_id"},
    ],
)
def test_unsafe_settings_stop_the_app(change: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match=r"RAZORPAY|live"):
        create_provider(razorpay_settings(**change))


def payments(*items: dict[str, Any]) -> dict[str, Any]:
    """As in https://razorpay.com/docs/api/orders/fetch-payments/, shortened."""
    entity = {
        "id": "pay_N8FUmetkCE2hZP",
        "entity": "payment",
        "amount": 100,
        "currency": "INR",
        "status": "captured",
        "order_id": "order_N8FRN5zTm5S3wx",
        "method": "upi",
        "amount_refunded": 0,
        "refund_status": None,
        "captured": True,
        "email": "buyer@example.com",
        "contact": "+910000000000",
        "vpa": "buyer@bank",
        "created_at": 1701688684,
    }
    return {
        "entity": "collection",
        "count": len(items),
        "items": [entity | item for item in items],
    }


async def test_payments_of_an_order_are_read_as_documented() -> None:
    def answer(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert str(request.url) == f"{API_URL}/v1/orders/order_N8FRN5zTm5S3wx/payments"
        login = base64.b64encode(b"rzp_test_id:key-secret").decode()
        assert request.headers["Authorization"] == f"Basic {login}"
        others = [
            {"id": f"pay_{status}", "status": status, "captured": False}
            for status in ("created", "authorized", "failed", "refunded")
        ]
        return httpx.Response(200, json=payments(*others, {}))

    [event] = await provider(answer).captured_payments("order_N8FRN5zTm5S3wx")
    assert (event.event_id, event.kind) == ("asked:pay_N8FUmetkCE2hZP", EventKind.CAPTURED)
    assert (event.payment_id, event.provider_order_id) == (
        "pay_N8FUmetkCE2hZP",
        "order_N8FRN5zTm5S3wx",
    )
    assert (event.amount_paise, event.currency) == (100, "INR")
    assert "buyer" not in json.dumps(event.payload)


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(404, json={}),
        httpx.Response(500),
        httpx.Response(200, content=b"<html>"),
        httpx.Response(200, json=[]),
        httpx.Response(200, json={"entity": "collection"}),
        httpx.Response(200, json=payments({"order_id": "order_of_somebody_else"})),
        httpx.Response(200, json=payments({"amount": 1.5})),
    ],
)
async def test_an_answer_that_cannot_be_trusted_is_no_answer(response: httpx.Response) -> None:
    with pytest.raises(PaymentProviderError):
        await provider(lambda _: response).captured_payments("order_N8FRN5zTm5S3wx")


async def test_the_reconcilers_provider_has_no_webhook_secret_and_accepts_no_webhook() -> None:
    settings = razorpay_settings(razorpay_webhook_secret=SecretStr(""))
    chosen = create_provider(settings, receives_webhooks=False)
    body = webhook()
    forged = {
        "X-Razorpay-Signature": hmac.new(b"", body, hashlib.sha256).hexdigest(),
        "x-razorpay-event-id": "evt",
    }
    with pytest.raises(InvalidSignature):
        chosen.parse_webhook(forged, body)
    await chosen.aclose()
