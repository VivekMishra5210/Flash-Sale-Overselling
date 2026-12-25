"""Buyers go through the whole journey while the payment provider misbehaves: 30% of the payment
attempts fail, 20% of the webhooks come twice, and some come after the hold has expired.

The mock's own books are the reference: every payment it captured must be on a paid order or marked
for refund. The expiry worker is the real one, in its own process.
"""

import asyncio
import json
import random
import signal
import uuid
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import pytest
import structlog
from sqlalchemy import exists, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app import main
from app.config import Settings
from app.db.models import Order, OutboxEvent, Payment, Reservation, Sale
from app.db.redis import create_redis
from app.services.invariants import CheckStatus, InvariantReport, check_sale
from app.strategies.base import InventoryStrategy
from app.strategies.factory import create_strategy
from app.strategies.local_lock import LocalLockStrategy
from mock_payment.main import MockSettings
from tests.conftest import SaleFactory
from tests.integration.test_workers import worker_process
from tests.payments import all_webhooks_delivered, shop_and_provider

logger = structlog.stdlib.get_logger(__name__)
Sessions = async_sessionmaker[AsyncSession]

HOLD_S = 2
DELAY_MS = 3000  # past the end of every hold
UNHAPPY = MockSettings(
    failure_rate=0.3, duplicate_rate=0.2, delay_rate=0.25, delay_ms=DELAY_MS, latency_ms=5, seed=5
)


@dataclass
class Tally:
    counts: Counter[str] = field(default_factory=Counter)
    server_errors: list[str] = field(default_factory=list)

    def note(self, response: httpx.Response) -> httpx.Response:
        if response.status_code >= 500:
            self.server_errors.append(response.text)
        return response


async def buyer(
    shop: httpx.AsyncClient,
    provider: httpx.AsyncClient,
    sale_id: uuid.UUID,
    number: int,
    tally: Tally,
) -> None:
    """Tries for a unit until the sale is really sold out; pays, with retries, or walks away."""
    rng = random.Random(number)
    customer = {"X-Customer-Id": f"buyer-{number}"}

    def new_key() -> dict[str, str]:
        return {**customer, "Idempotency-Key": str(uuid.uuid4())}

    await asyncio.sleep(rng.uniform(0, 1.5))
    for _ in range(12):
        reserved = tally.note(
            await shop.post(
                f"/v1/sales/{sale_id}/reservations", json={"quantity": 1}, headers=new_key()
            )
        )
        if reserved.status_code == 201:
            break
        await asyncio.sleep(rng.uniform(0.2, 0.5))
    else:
        tally.counts["no unit"] += 1
        return

    hold = f"/v1/reservations/{reserved.json()['id']}"
    key = new_key()
    # An impatient buyer: the same request twice at once.
    answers = [
        tally.note(answer)
        for answer in await asyncio.gather(
            *(shop.post(f"{hold}/checkout", headers=key) for _ in range(2))
        )
    ]
    started = [answer.json() for answer in answers if answer.status_code == 201]
    if not started:
        tally.counts["checkout refused: " + "+".join(a.json()["code"] for a in answers)] += 1
        return
    if rng.random() < 0.15:
        tally.counts["left without paying"] += 1
        return
    assert all(order["id"] == started[0]["id"] for order in started)
    for _ in range(4):
        paid = await provider.post(f"/orders/{started[0]['provider_order_id']}/pay")
        if paid.json()["status"] == "captured":
            tally.counts["paid"] += 1
            break
        await asyncio.sleep(rng.uniform(0, 0.2))
    else:
        tally.counts["gave up paying"] += 1
    if rng.random() < 0.15:  # changes their mind, perhaps after having paid
        tally.note(await shop.delete(hold, headers=customer))


@dataclass(frozen=True)
class Journey:
    report: InvariantReport
    tally: Tally
    stats: dict[str, Any]  # the provider's books


async def run_journey(
    settings: Settings, sessions: Sessions, sale_id: uuid.UUID, worker_log: Path
) -> Journey:
    """70 buyers against the API, with the expiry worker as a separate process, as in production.
    Checks what must hold whatever the strategy does to the stock: where the money went."""
    redis = create_redis(settings.redis_url)
    strategy = create_strategy(settings, redis)
    async with sessions() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.id == sale_id).values(hold_ttl_seconds=HOLD_S)
        )
        await strategy.warm(session, sale_id)
    tally = Tally()
    async with (
        shop_and_provider(settings, UNHAPPY) as (shop, provider),
        worker_process(
            settings,
            "workers.expiry_worker",
            worker_log,
            INVENTORY_STRATEGY=settings.inventory_strategy,
            EXPIRY_INTERVAL_MS="50",
        ) as worker,
        worker_process(
            settings,
            "workers.stream_persister",
            worker_log.with_name("persister.log"),
            INVENTORY_STRATEGY=settings.inventory_strategy,
        ) as persister,
    ):
        await asyncio.gather(*(buyer(shop, provider, sale_id, n, tally) for n in range(70)))
        await all_webhooks_delivered(provider)
        await wait_until_settled(sessions, strategy, sale_id)
        for process in (worker, persister):
            process.send_signal(signal.SIGTERM)
            assert await asyncio.wait_for(process.wait(), timeout=10) == 0
        stats = (await provider.get("/stats")).json()

    async with sessions() as session:
        orders = Counter(
            await session.scalars(select(Order.status).where(Order.sale_id == sale_id))
        )
        payments = {
            row.provider_payment_id: (row.payment, row.order)
            for row in await session.execute(
                select(
                    Payment.provider_payment_id,
                    Payment.status.label("payment"),
                    Order.status.label("order"),
                )
                .join(Order, Order.id == Payment.order_id)
                .where(Order.sale_id == sale_id)
            )
        }
        outbox = Counter(
            await session.scalars(
                select(OutboxEvent.event_type)
                .join(Order, Order.id == OutboxEvent.aggregate_id)
                .where(Order.sale_id == sale_id)
            )
        )
    async with sessions() as session:
        report = await check_sale(session, sale_id, strategy)
    await redis.aclose()
    assert report is not None
    s = report.snapshot
    logger.info(  # shown by `uv run pytest -s`
        "JOURNEY",
        strategy=settings.inventory_strategy,
        buyers=dict(tally.counts),
        payments_captured=len(stats["captured"]),
        payments_failed=len(stats["failed"]),
        webhooks_doubled=stats["duplicated_webhooks"],
        webhooks_delayed=stats["delayed_webhooks"],
        webhooks_redelivered=stats["redelivered_webhooks"],
        orders=dict(orders),
        reservations=s.reservations,
        stock=f"{s.available}+{s.held}+{s.sold} of {s.total_units}",
        returned_units_lost=s.ledger_available - s.available,
        violated=sorted(violated(report)),
    )

    assert tally.server_errors == []
    assert stats["undelivered_webhooks"] == 0
    persisted = read_log(worker_log.with_name("persister.log"))
    if strategy.in_redis:
        assert any(entry["event"] == "events_persisted" for entry in persisted)
    # The worker logs a failed tick, for example a deadlock, and carries on.
    log = read_log(worker_log)
    assert any(entry["event"] == "holds_expired" for entry in log)
    assert [entry for entry in log + persisted if entry["level"] in ("warning", "error")] == []
    # Compared with the provider's books, payment by payment.
    settled = {("CAPTURED", "PAID"), ("REFUND_REQUIRED", "REFUND_REQUIRED")}
    assert {payments[payment] for payment in stats["captured"]} <= settled
    assert {payments[payment][0] for payment in stats["failed"]} == {"FAILED"}
    assert len(payments) == len(stats["captured"]) + len(stats["failed"])
    assert outbox == Counter(
        {"order.confirmed": orders["PAID"], "refund.required": orders["REFUND_REQUIRED"]}
    )
    # The run was as unhappy as promised.
    assert min(len(stats["failed"]), stats["duplicated_webhooks"], stats["delayed_webhooks"]) > 0
    assert orders["FAILED"] > 0
    assert orders["PAID"] > 0
    return Journey(report, tally, stats)


async def wait_until_settled(
    sessions: Sessions, strategy: InventoryStrategy, sale_id: uuid.UUID
) -> None:
    """Until the worker processes have dealt with every unpaid hold and order, and every event."""

    async def in_redis(session: AsyncSession) -> bool:
        found = await strategy.redis_state(session, sale_id)
        return found is not None and (found.held > 0 or found.waiting_events > 0)

    unsettled = select(
        exists().where(Reservation.sale_id == sale_id, Reservation.status == "HELD")
        | exists().where(Order.sale_id == sale_id, Order.status == "PENDING_PAYMENT")
    )
    async with asyncio.timeout(20), sessions() as session:
        while await in_redis(session) or await session.scalar(unsettled):  # noqa: ASYNC110 (another process does it)
            await asyncio.sleep(0.05)


def read_log(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def violated(report: InvariantReport) -> set[str]:
    return {check.id for check in report.checks if check.status is CheckStatus.FAIL}


@pytest.mark.parametrize("strategy", ["pessimistic", "atomic", "optimistic", "redis_lua"])
@pytest.mark.usefixtures("redis")  # emptied: the persister would find events of other tests
async def test_every_invariant_holds_and_no_payment_is_lost(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    tmp_path: Path,
    strategy: str,
) -> None:
    chosen = settings.model_copy(update={"inventory_strategy": strategy})
    journey = await run_journey(
        chosen, sessionmaker, await make_sale(units=30), tmp_path / "worker.log"
    )
    assert journey.report.ok, journey.report.checks
    assert journey.report.snapshot.held == 0
    if strategy != "optimistic":  # which may ask for a repeat when it loses too often
        assert journey.stats["redelivered_webhooks"] == 0


@pytest.mark.usefixtures("redis")  # emptied: the persister would find events of other tests
async def test_local_lock_loses_units_returned_by_the_expiry_worker(
    settings: Settings,
    sessionmaker: Sessions,
    make_sale: SaleFactory,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Evidence, not a failure: the worker is another process, so the API's lock does not stop it.
    A reserve that read the counters before an expiry writes them back after it.

    As in the naive tests, a pause between the read and the write makes sure that they overlap."""
    monkeypatch.setattr(main, "create_strategy", lambda *_: LocalLockStrategy(race_delay_ms=100))
    chosen = settings.model_copy(update={"inventory_strategy": "local_lock"})
    journey = await run_journey(
        chosen, sessionmaker, await make_sale(units=30), tmp_path / "worker.log"
    )
    s = journey.report.snapshot
    lost = s.ledger_available - s.available
    assert lost > 0
    assert (s.held, s.held_units) == (lost, 0)  # still counted as held, but nobody holds them
    assert s.available + s.held + s.sold == s.total_units  # the row alone looks healthy
    # Units are lost, not sold twice, and the money is right (checked by run_journey).
    assert violated(journey.report) == {"I2", "I5"}
