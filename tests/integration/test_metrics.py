"""Metrics of real requests, sales and workers."""

import asyncio
import re
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from httpx import AsyncClient
from prometheus_client import REGISTRY
from redis.asyncio import Redis
from sqlalchemy import func, insert, select, text, update

from app.config import Settings
from app.db.models import (
    Order,
    OrderStatus,
    OutboxEvent,
    Payment,
    PaymentStatus,
    Reservation,
    ReviewReason,
    Sale,
    SaleStatus,
)
from app.db.session import create_engine
from app.observability.metrics import RESERVE_RESULTS, PoolUse
from app.services.overview import SALES_SHOWN, read_overview
from app.services.reservations import create_reservation
from app.strategies.atomic import AtomicStrategy
from app.strategies.pessimistic import PessimisticStrategy
from app.strategies.redis_lua import RedisLuaStrategy
from tests.concurrency.helpers import Sessions, attempt, make_overdue
from tests.conftest import ClientFactory, SaleFactory
from tests.integration.test_crashes import wait_for
from tests.integration.test_redis_lua import warm
from tests.integration.test_workers import worker_process
from tests.payments import FakeProvider

# Everything that may ever be a label. Before you add one: how many values can it have in a year?
LABELS = {
    "method", "route", "status",  # the routes of the app
    "result", "kind", "action", "step", "loop", "state",  # fixed lists in the code
    "sale_id",  # at most SALES_SHOWN sales, only on flashguard_sale_units
    "le",  # the buckets of a histogram
}  # fmt: skip


def value(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(f"flashguard_{name}", labels) or 0.0


def our_series() -> dict[tuple[str, tuple[tuple[str, str], ...]], float]:
    return {
        (sample.name, tuple(sorted(sample.labels.items()))): sample.value
        for metric in REGISTRY.collect()
        for sample in metric.samples
        if sample.name.startswith("flashguard_")
    }


async def test_series_do_not_grow_with_customers_ids_or_urls(
    settings: Settings, client_factory: ClientFactory, make_sale: SaleFactory
) -> None:
    async with client_factory(settings.model_copy(update={"inventory_strategy": "atomic"})) as api:

        async def round_of_requests(buyers: int) -> None:
            sale_id = await make_sale(units=5)
            for _ in range(buyers):
                headers = {"X-Customer-Id": uuid.uuid4().hex, "Idempotency-Key": uuid.uuid4().hex}
                url = f"/v1/sales/{sale_id}/reservations"
                made = await api.post(url, json={"quantity": 1}, headers=headers)
                if made.status_code == 201:
                    await api.post(
                        f"/v1/reservations/{made.json()['id']}/checkout", headers=headers
                    )
                    await api.delete(f"/v1/reservations/{made.json()['id']}", headers=headers)
                missing = uuid.uuid4()
                await api.post(f"/v1/sales/{missing}/reservations", json={}, headers=headers)
                await api.post(f"/v1/sales/{missing}/reservations", json={"quantity": 1},
                               headers=headers)  # fmt: skip
                await api.get(f"/v1/orders/{missing}", headers=headers)
                await api.get(f"/{uuid.uuid4().hex}")
                await api.request(uuid.uuid4().hex[:6].upper(), "/healthz")

        await round_of_requests(10)
        known = set(our_series())
        await round_of_requests(40)
        assert set(our_series()) == known
    assert {label for _, labels in known for label, _ in labels} <= LABELS
    everything = str(known)
    assert not re.search(r"[0-9a-f]{8}-[0-9a-f]{4}|[0-9a-f]{32}", everything), "an id is a label"
    assert "/v1/sales/{sale_id}/reservations" in everything


async def test_buyers_cannot_read_the_metrics(client: AsyncClient) -> None:
    assert (await client.get("/metrics")).status_code == 404


async def test_every_answer_to_a_reserve_is_counted_once(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=1)

    def counted() -> dict[str, float]:
        return {name: value("reservations_total", result=name) for name in RESERVE_RESULTS}

    async def reserve(buyer: str, sale: uuid.UUID = sale_id) -> None:
        async with sessionmaker() as session:
            await create_reservation(
                session, AtomicStrategy(), sale_id=sale, customer_id=buyer, quantity=1,
                idempotency_key=buyer,
            )  # fmt: skip

    before = counted()
    await reserve("a")
    await reserve("a")  # a repeat, not a second unit
    with pytest.raises(Exception, match="Not enough units"):
        await reserve("b")
    with pytest.raises(Exception, match="No sale"):
        await reserve("c", uuid.uuid4())
    grown = {name: now - before[name] for name, now in counted().items() if now != before[name]}
    assert grown == {"HELD": 1, "REPLAYED": 1, "SOLD_OUT": 1, "SALE_NOT_FOUND": 1}


async def test_a_wait_for_the_row_lock_is_measured(
    sessionmaker: Sessions, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(units=5)
    before = value("lock_wait_seconds_sum")
    async with sessionmaker() as other, other.begin():
        await other.execute(
            text("SELECT 1 FROM inventory WHERE sale_id = :id FOR UPDATE"), {"id": sale_id}
        )
        waiting = asyncio.create_task(attempt(sessionmaker, PessimisticStrategy(), sale_id, "a"))
        await asyncio.sleep(0.4)
    assert await waiting == "RESERVED"
    assert value("lock_wait_seconds_sum") - before > 0.3


async def test_the_pool_counts_seconds_in_use(settings: Settings) -> None:
    engine = create_engine(settings.database_url, pool_size=2)
    use = PoolUse(engine, 2)

    def busy() -> float:
        return next(iter(use.collect())).samples[0].value

    async with engine.connect() as one, engine.connect() as two:
        await one.execute(select(1))
        await two.execute(select(1))
        began = busy()
        await asyncio.sleep(0.2)
        assert 0.35 < busy() - began < 1.5  # two connections, counted while still in use
    after = busy()
    await asyncio.sleep(0.1)
    assert busy() == after
    # A connection that breaks is given back too.
    with pytest.raises(Exception, match=r"terminat|closed"):
        async with engine.connect() as broken:
            await broken.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))
    after = busy()
    await asyncio.sleep(0.1)
    assert busy() == after
    await engine.dispose()


async def test_the_overview_sees_what_is_behind(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis, redis_lua: RedisLuaStrategy
) -> None:
    async def look() -> Any:
        async with sessionmaker() as session:
            return await read_overview(session, redis)

    before = await look()
    # A sale in Postgres with an overdue hold, sold twice as often as it has units.
    sale_id = await make_sale(units=1)
    assert await attempt(sessionmaker, AtomicStrategy(), sale_id, "a") == "RESERVED"
    async with sessionmaker() as session, session.begin():
        hold = (
            await session.execute(select(Reservation).where(Reservation.sale_id == sale_id))
        ).scalar_one()
        tenant_id = hold.tenant_id
        common = {"tenant_id": tenant_id, "sale_id": sale_id, "status": "HELD", "quantity": 1}
        await session.execute(
            insert(Reservation).values(
                id=uuid.uuid4(), customer_id="b", expires_at=func.now() + timedelta(hours=1),
                **common,
            )
        )  # fmt: skip
        order_id = uuid.uuid4()
        await session.execute(
            insert(Order).values(
                id=order_id, tenant_id=tenant_id, sale_id=sale_id, reservation_id=hold.id,
                customer_id="a", amount_paise=100, currency="INR", provider="mock",
                status=OrderStatus.FAILED, review_reason=ReviewReason.PROVIDER_SILENT,
            )
        )  # fmt: skip
        await session.execute(
            insert(Payment).values(
                id=uuid.uuid4(), tenant_id=tenant_id, order_id=order_id, provider="mock",
                provider_payment_id=uuid.uuid4().hex, amount_paise=100, currency="INR",
                status=PaymentStatus.REFUND_REQUIRED, raw_payload={},
            )
        )  # fmt: skip
        await session.execute(
            insert(OutboxEvent).values(
                tenant_id=tenant_id, aggregate_type="order", aggregate_id=order_id,
                event_type="order.confirmed", payload={},
                created_at=func.now() - timedelta(hours=30),
            )
        )  # fmt: skip
    await make_overdue(sessionmaker, sale_id=sale_id)
    # A sale in Redis, whose events nobody has applied yet.
    in_redis = await make_sale(units=5)
    await warm(sessionmaker, redis_lua, in_redis)
    assert await attempt(sessionmaker, redis_lua, in_redis, "a") == "RESERVED"

    now = await look()
    units = {sale.id: (sale.available, sale.held, sale.sold) for sale in now.sales}
    assert units[in_redis] == (4, 1, 0)  # from Redis; Postgres still says 5, 0, 0
    assert units[sale_id] == (0, 1, 0)
    assert now.oversold == before.oversold + 1
    assert now.overdue_s > 0
    assert now.stream_events == 1
    assert now.stream_lag_s >= 0
    assert now.outbox_events == before.outbox_events + 1
    assert now.outbox_lag_s > 29 * 3600
    assert now.orders_to_review == before.orders_to_review + 1
    assert now.refunds_last_day == before.refunds_last_day + 1

    # An overdue hold in Redis is seen there.
    async with sessionmaker() as session:
        epoch = await session.scalar(select(Sale.stock_epoch).where(Sale.id == in_redis))
    assert epoch is not None
    assert await redis_lua.stock.oldest_overdue_s([epoch]) == 0
    holds = f"fg:{epoch}:holds"
    [hold_id] = await redis.zrange(holds, 0, 0)
    await redis.zadd(holds, {str(hold_id): 1})
    assert await redis_lua.stock.oldest_overdue_s([epoch]) > 10_000


async def test_only_recent_sales_are_named(
    sessionmaker: Sessions, make_sale: SaleFactory, redis: Redis
) -> None:
    old = await make_sale(status=SaleStatus.ENDED, starts_in_s=-9000, ends_in_s=-3700)
    for _ in range(SALES_SHOWN + 3):
        await make_sale(units=1, starts_in_s=-1)
    async with sessionmaker() as session:
        shown = (await read_overview(session, redis)).sales
    assert len(shown) == SALES_SHOWN
    assert old not in {sale.id for sale in shown}
    async with sessionmaker() as session, session.begin():
        await session.execute(
            update(Sale).where(Sale.starts_at < func.now()).values(ends_at=func.now())
        )


@pytest.mark.parametrize("module", ["reconciler", "expiry_worker"])
async def test_a_worker_reports_its_rounds(
    settings: Settings, redis: Redis, tmp_path: Path, module: str
) -> None:
    port = {"reconciler": 19102, "expiry_worker": 19103}[module]
    environment = {"METRICS_PORT": str(port), "METRICS_INTERVAL_MS": "100",
                   "MOCK_PAYMENT_URL": "http://127.0.0.1:1"}  # fmt: skip
    wanted = {
        "reconciler": ['{loop="measure"}', "flashguard_oversold_units", "flashguard_queue_waiting"],
        "expiry_worker": ['{loop="delete_old_keys"}', "flashguard_db_pool_size 1.0"],
    }[module]
    log = tmp_path / "log"
    async with (
        worker_process(settings, f"workers.{module}", log, **environment),
        httpx.AsyncClient(trust_env=False) as http,
    ):

        async def reported() -> bool:
            try:
                text = (await http.get(f"http://127.0.0.1:{port}/metrics")).text
            except httpx.HTTPError:
                return False
            return all(line in text for line in wanted)

        await wait_for(reported)


async def test_a_round_that_fails_does_not_count_as_a_success(
    settings: Settings, tmp_path: Path
) -> None:
    broken = settings.model_copy(
        update={"database_url": "postgresql+asyncpg://flashguard:flashguard@127.0.0.1:1/none"}
    )
    environment = {"METRICS_PORT": "19104", "OUTBOX_INTERVAL_MS": "50"}
    log = tmp_path / "log"
    async with (
        worker_process(broken, "workers.outbox_relay", log, **environment),
        httpx.AsyncClient(trust_env=False) as http,
    ):

        async def read(name: str) -> float:
            try:
                answer = (await http.get("http://127.0.0.1:19104/metrics")).text
            except httpx.HTTPError:
                return 0
            found = re.search(rf'^flashguard_{name}{{loop="tick"}} (\S+)$', answer, re.M)
            return float(found[1]) if found else 0

        async def failed_twice() -> bool:
            return await read("worker_failures_total") >= 2

        await wait_for(failed_twice)
        began = await read("worker_last_success_timestamp_seconds")
        failures = await read("worker_failures_total")

        async def failed_again() -> bool:
            return await read("worker_failures_total") > failures

        await wait_for(failed_again)
        assert await read("worker_last_success_timestamp_seconds") == began


async def test_checkout_through_the_fake_provider_is_a_known_route(
    settings: Settings, client_factory: ClientFactory
) -> None:
    async with client_factory(settings, FakeProvider()) as api:
        await api.post(f"/v1/reservations/{uuid.uuid4()}/checkout", headers={})
    route = "/v1/reservations/{reservation_id}/checkout"
    assert any(("route", route) in labels for _, labels in our_series())
