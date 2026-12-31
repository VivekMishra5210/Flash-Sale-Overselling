"""The provider client and the mock service, without Postgres and without a network."""

import asyncio
import hashlib
import hmac
import json
import uuid
from collections.abc import Callable, Coroutine
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request, Response
from pydantic import SecretStr

from app.config import Settings
from app.services.payments.base import (
    EventKind,
    InvalidSignature,
    InvalidWebhook,
    PaymentProviderError,
    without_personal_data,
)
from app.services.payments.factory import create_provider
from app.services.payments.mock import MockProvider
from mock_payment.main import MockSettings, create_mock_app

SECRET = "s3cret"
ORDER_ID = uuid.uuid4()
Handler = Callable[[httpx.Request], Coroutine[None, None, httpx.Response]]


def provider(transport: httpx.AsyncBaseTransport, timeout_s: float = 5) -> MockProvider:
    client = httpx.AsyncClient(transport=transport, base_url="http://provider")
    return MockProvider(client, timeout_s, SECRET)


def answering(handler: Handler, timeout_s: float = 5) -> MockProvider:
    return provider(httpx.MockTransport(handler), timeout_s)


def signed(body: bytes, secret: str = SECRET) -> dict[str, str]:
    signature = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return {"X-Mock-Signature": signature, "X-Mock-Event-Id": "evt_1"}


def webhook(event: str = "payment.captured", **payment: Any) -> bytes:
    fields = {"id": "pay_1", "order_id": "order_1", "amount": 500, "currency": "INR"} | payment
    return json.dumps({"event": event, "payment": fields}).encode()


async def test_same_receipt_gives_the_same_order() -> None:
    client = provider(httpx.ASGITransport(create_mock_app(MockSettings())))
    first = await client.create_order(ORDER_ID, 500, "INR")
    assert await client.create_order(ORDER_ID, 500, "INR") == first
    assert await client.create_order(uuid.uuid4(), 500, "INR") != first
    with pytest.raises(PaymentProviderError):  # the receipt belongs to another amount
        await client.create_order(ORDER_ID, 501, "INR")


async def test_slow_provider_is_given_up_after_two_attempts() -> None:
    calls = 0

    async def hang(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        await asyncio.sleep(60)
        raise AssertionError

    async with asyncio.timeout(2):
        with pytest.raises(PaymentProviderError, match="TimeoutError"):
            await answering(hang, timeout_s=0.05).create_order(ORDER_ID, 500, "INR")
    assert calls == 2


@pytest.mark.parametrize("problem", ["error", 500, 429])
async def test_one_temporary_problem_is_retried(problem: str | int) -> None:
    calls = 0

    async def flaky(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            if isinstance(problem, int):
                return httpx.Response(problem)
            raise httpx.ConnectError("refused")
        return httpx.Response(201, json={"id": "order_1", **json.loads(request.content)})

    assert await answering(flaky).create_order(ORDER_ID, 500, "INR") == "order_1"


@pytest.mark.parametrize(
    "answer",
    [
        {"id": "order_1", "amount": 501, "currency": "INR", "receipt": str(ORDER_ID)},
        {"id": "order_1", "amount": 500, "currency": "USD", "receipt": str(ORDER_ID)},
        {"id": "order_1", "amount": 500, "currency": "INR", "receipt": "another"},
        {"id": "order_1", "amount": "500", "currency": "INR", "receipt": str(ORDER_ID)},
        {"error": "?"},
    ],
)
async def test_answer_about_another_order_is_refused(answer: dict[str, Any]) -> None:
    async def wrong(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=answer)

    with pytest.raises(PaymentProviderError):
        await answering(wrong).create_order(ORDER_ID, 500, "INR")


def test_signed_webhook_is_parsed() -> None:
    body = webhook("payment.failed")
    event = answering(lambda _: NotImplemented).parse_webhook(signed(body), body)
    assert event is not None
    assert (event.event_id, event.kind, event.payment_id) == ("evt_1", EventKind.FAILED, "pay_1")
    assert (event.provider_order_id, event.amount_paise, event.currency) == ("order_1", 500, "INR")


def test_signature_covers_the_raw_body() -> None:
    parse = answering(lambda _: NotImplemented).parse_webhook
    body = webhook()
    same_json = json.dumps(json.loads(body), indent=1).encode()
    for headers, received in (
        (signed(body), body.replace(b"500", b"100")),
        (signed(body), same_json),  # equal once parsed, but not what was signed
        (signed(body, "other secret"), body),
        (signed(body, ""), body),
        ({"X-Mock-Event-Id": "evt_1"}, body),
        ({"X-Mock-Event-Id": "evt_1", "X-Mock-Signature": "é"}, body),
    ):
        with pytest.raises(InvalidSignature):
            parse(headers, received)


def test_signed_but_unusable_webhooks() -> None:
    parse = answering(lambda _: NotImplemented).parse_webhook
    other = webhook("payment.authorized")
    assert parse(signed(other), other) is None
    for body in (b"{", b"[]", webhook(amount=500.5), webhook(amount="500"), webhook(id=None)):
        with pytest.raises(InvalidWebhook):
            parse(signed(body), body)
    body = webhook()
    headers = signed(body)
    del headers["X-Mock-Event-Id"]
    with pytest.raises(InvalidWebhook):
        parse(headers, body)


def test_personal_data_is_removed_at_every_level() -> None:
    payload = {"id": 1, "email": "x", "payment": [{"contact": "y", "bank": "B", "card": {"n": 1}}]}
    assert without_personal_data(payload) == {"id": 1, "payment": [{"bank": "B"}]}


def test_payments_without_an_order_are_ignored() -> None:
    """Our checkout always creates an order first, so this is not about us (D39)."""
    body = webhook(order_id=None)
    assert answering(lambda _: NotImplemented).parse_webhook(signed(body), body) is None


def test_mock_payments_are_refused_in_production() -> None:
    prod = Settings(environment="prod")  # fine for a worker that asks no provider
    with pytest.raises(ValueError, match="not allowed"):
        create_provider(prod)


@pytest.mark.parametrize("secret", ["", "  "])
def test_an_empty_webhook_secret_stops_the_app(secret: str) -> None:
    """Anybody could sign with it."""
    settings = Settings(environment="test", mock_webhook_secret=SecretStr(secret))
    with pytest.raises(ValueError, match="MOCK_WEBHOOK_SECRET"):
        create_provider(settings)


def test_settings_hide_the_webhook_secret() -> None:
    assert SECRET not in repr(Settings(mock_webhook_secret=SecretStr(SECRET)))


@pytest.mark.parametrize("status", [400, 401, 500])
async def test_failures_never_repeat_what_the_provider_said(status: int) -> None:
    async def refuse(_: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"error": "something-private"})

    with pytest.raises(PaymentProviderError, match=str(status)) as failure:
        await answering(refuse).create_order(ORDER_ID, 500, "INR")
    assert "something-private" not in str(failure.value)


def paid(**changes: Any) -> dict[str, Any]:
    """One payment in the answer to "was this order paid?"."""
    payment = {"id": "pay_1", "order_id": "order_1", "amount": 500, "currency": "INR"}
    return payment | {"status": "captured", "email": "buyer@example.com"} | changes


async def test_only_captured_payments_count_as_paid() -> None:
    async def answer(request: httpx.Request) -> httpx.Response:
        assert (request.method, request.url.path) == ("GET", "/orders/order_1/payments")
        others = [
            paid(id=f"pay_{status}", status=status)
            for status in ("created", "authorized", "failed", "refunded")
        ]
        return httpx.Response(200, json=[*others, paid()])

    [event] = await answering(answer).captured_payments("order_1")
    assert (event.event_id, event.kind) == ("asked:pay_1", EventKind.CAPTURED)
    assert (event.payment_id, event.provider_order_id) == ("pay_1", "order_1")
    assert (event.amount_paise, event.currency) == (500, "INR")
    assert "buyer" not in json.dumps(event.payload)


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(404, json=[]),
        httpx.Response(500),
        httpx.Response(200, content=b"<html>"),
        httpx.Response(200, json={}),
        httpx.Response(200, json=[paid(order_id="order_of_somebody_else")]),
        httpx.Response(200, json=[paid(order_id=None)]),
        httpx.Response(200, json=[paid(amount=1.5)]),
    ],
)
async def test_an_answer_that_cannot_be_trusted_is_no_answer(response: httpx.Response) -> None:
    async def answer(_: httpx.Request) -> httpx.Response:
        return response

    with pytest.raises(PaymentProviderError):
        await answering(answer).captured_payments("order_1")


async def test_mock_service_sends_signed_webhooks_until_accepted() -> None:
    receiver = FastAPI()
    received: list[tuple[str, bytes]] = []

    @receiver.post("/hook")
    async def hook(request: Request) -> Response:
        body = await request.body()
        expected = hmac.new(SECRET.encode(), body, hashlib.sha256).hexdigest()
        assert request.headers["x-mock-signature"] == expected
        received.append((request.headers["x-mock-event-id"], body))
        return Response(status_code=500 if len(received) == 1 else 200)

    settings = MockSettings(
        webhook_url="http://api/hook", webhook_secret=SecretStr(SECRET), duplicate_rate=1
    )
    app = create_mock_app(settings, httpx.AsyncClient(transport=httpx.ASGITransport(receiver)))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://provider"
    ) as buyer:
        order = {"amount": 500, "currency": "INR", "receipt": "r"}
        order_id = (await buyer.post("/orders", json=order)).json()["id"]
        assert (await buyer.post(f"/orders/{order_id}/pay")).json()["status"] == "captured"
        assert (await buyer.post(f"/orders/{order_id}/pay")).status_code == 409
        for _ in range(500):
            stats = (await buyer.get("/stats")).json()
            if not stats["pending_webhooks"]:
                break
            await asyncio.sleep(0.01)
    assert len(received) == 3  # two copies, and the refused one again
    assert len(set(received)) == 1  # always the same event
    assert (stats["redelivered_webhooks"], stats["undelivered_webhooks"]) == (1, 0)
