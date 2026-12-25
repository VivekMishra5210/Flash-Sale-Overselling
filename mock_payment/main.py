"""A stand-in for a payment provider, with failures on demand. Imports nothing from `app`.

    uvicorn mock_payment.main:create_mock_app --factory --port 8001

POST /orders            create an order; the same receipt returns the same order
POST /orders/{id}/pay   play the buyer: one payment attempt, reported by a signed webhook
GET  /orders/{id}/payments   its payment attempts, for shops whose webhook did not arrive
GET  /stats             what happened so far, for tests and the journey script

Everything is in memory: a restart forgets all orders.
"""

import asyncio
import hashlib
import hmac
import json
import random
import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

DELIVERY_ATTEMPTS = 12


class MockSettings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="MOCK_", extra="ignore")

    webhook_url: str = "http://localhost:8000/v1/webhooks/payments/mock"
    webhook_secret: SecretStr = SecretStr("dev-mock-webhook-secret")
    latency_ms: int = Field(default=0, ge=0)  # before every answer
    failure_rate: float = Field(default=0, ge=0, le=1)  # payment attempts that fail
    duplicate_rate: float = Field(default=0, ge=0, le=1)  # webhooks sent twice at once
    delay_rate: float = Field(default=0, ge=0, le=1)  # webhooks held back for `delay_ms`
    delay_ms: int = Field(default=0, ge=0)
    lose_rate: float = Field(default=0, ge=0, le=1)  # webhooks that are never sent
    seed: int | None = None


class OrderIn(BaseModel):
    amount: int = Field(gt=0)
    currency: str
    receipt: str


class OrderOut(OrderIn):
    id: str
    status: str = "created"


class PaymentOut(BaseModel):
    id: str
    order_id: str
    amount: int
    currency: str
    status: str


class Stats(BaseModel):
    orders: int = 0
    captured: list[str] = []  # payment ids
    failed: list[str] = []
    duplicated_webhooks: int = 0
    delayed_webhooks: int = 0
    redelivered_webhooks: int = 0  # sent again after a non-2xx answer
    undelivered_webhooks: int = 0  # given up
    lost_webhooks: int = 0
    pending_webhooks: int = 0


@dataclass
class State:
    settings: MockSettings
    client: httpx.AsyncClient
    random: random.Random
    orders: dict[str, OrderOut] = field(default_factory=dict)
    by_receipt: dict[str, OrderOut] = field(default_factory=dict)
    payments: dict[str, list[PaymentOut]] = field(default_factory=dict)  # by order id
    stats: Stats = field(default_factory=Stats)
    tasks: set[asyncio.Task[None]] = field(default_factory=set)

    def announce(self, payment: PaymentOut) -> None:
        if self.settings.lose_rate and self.random.random() < self.settings.lose_rate:
            self.stats.lost_webhooks += 1
            return
        body = json.dumps(
            {"event": f"payment.{payment.status}", "payment": payment.model_dump()}
        ).encode()
        secret = self.settings.webhook_secret.get_secret_value().encode()
        headers = {
            "Content-Type": "application/json",
            "X-Mock-Event-Id": f"evt_{secrets.token_hex(8)}",
            "X-Mock-Signature": hmac.new(secret, body, hashlib.sha256).hexdigest(),
        }
        copies = 1
        if self.random.random() < self.settings.duplicate_rate:
            copies = 2
            self.stats.duplicated_webhooks += 1
        delay_s = 0.0
        if self.random.random() < self.settings.delay_rate:
            delay_s = self.settings.delay_ms / 1000
            self.stats.delayed_webhooks += 1
        for _ in range(copies):
            task = asyncio.create_task(self._deliver(body, headers, delay_s))
            self.tasks.add(task)  # asyncio itself keeps only a weak reference
            task.add_done_callback(self.tasks.discard)

    async def _deliver(self, body: bytes, headers: dict[str, str], delay_s: float) -> None:
        """At-least-once delivery: anything but a 2xx is sent again, with growing pauses."""
        await asyncio.sleep(delay_s)
        for attempt in range(DELIVERY_ATTEMPTS):
            if attempt:
                self.stats.redelivered_webhooks += 1
                await asyncio.sleep(min(2.0, 0.05 * 2**attempt))
            try:
                response = await self.client.post(
                    self.settings.webhook_url, content=body, headers=headers
                )
            except httpx.HTTPError:
                continue
            if response.is_success:
                return
        self.stats.undelivered_webhooks += 1


def create_mock_app(
    settings: MockSettings | None = None, client: httpx.AsyncClient | None = None
) -> FastAPI:
    """`client` sends the webhooks; tests pass one that calls the API in the same process."""
    chosen = settings or MockSettings()
    state = State(chosen, client or httpx.AsyncClient(timeout=5), random.Random(chosen.seed))

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        for task in state.tasks:
            task.cancel()
        await asyncio.gather(*state.tasks, return_exceptions=True)
        await state.client.aclose()

    app = FastAPI(title="Mock payment provider", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/orders", status_code=201)
    async def create_order(data: OrderIn) -> OrderOut:
        await asyncio.sleep(chosen.latency_ms / 1000)
        order = state.by_receipt.get(data.receipt)
        if order is None:
            order = OrderOut(id=f"order_{secrets.token_hex(8)}", **data.model_dump())
            state.orders[order.id] = state.by_receipt[data.receipt] = order
            state.stats.orders += 1
        elif (order.amount, order.currency) != (data.amount, data.currency):
            raise HTTPException(400, "receipt already used for a different order")
        return order

    @app.post("/orders/{order_id}/pay")
    async def pay(order_id: str) -> PaymentOut:
        order = state.orders.get(order_id)
        if order is None:
            raise HTTPException(404, "no such order")
        await asyncio.sleep(chosen.latency_ms / 1000)
        if order.status == "paid":
            raise HTTPException(409, "order is already paid")
        failed = state.random.random() < chosen.failure_rate
        order.status = "attempted" if failed else "paid"
        payment = PaymentOut(
            id=f"pay_{secrets.token_hex(8)}",
            order_id=order.id,
            amount=order.amount,
            currency=order.currency,
            status="failed" if failed else "captured",
        )
        (state.stats.failed if failed else state.stats.captured).append(payment.id)
        state.payments.setdefault(order.id, []).append(payment)
        state.announce(payment)
        return payment

    @app.get("/orders/{order_id}/payments")
    async def payments(order_id: str) -> list[PaymentOut]:
        if order_id not in state.orders:
            raise HTTPException(404, "no such order")
        await asyncio.sleep(chosen.latency_ms / 1000)
        return state.payments.get(order_id, [])

    @app.get("/stats")
    async def stats() -> Stats:
        return state.stats.model_copy(update={"pending_webhooks": len(state.tasks)})

    return app
