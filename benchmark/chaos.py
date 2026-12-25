"""Chaos: break something during a sale, let it recover, and check that every promise was kept.

    uv run python -m benchmark.chaos [C1 C1b ...] [--strategy redis_lua] [--repeat 3] [--keep]

It starts its own Compose stack (chaos_stack.py) and never touches the dev stack. Each run has a new
sale with fewer units than buyers. Buyers behave like real clients: they repeat a request with the
same key until they get a final answer, then pay, release or wait. Afterwards every answer they got
is compared with the database.

Results go to benchmark/results/chaos-<time>.json. Exits 0 if every run passed.
"""

import argparse
import asyncio
import json
import os
import random
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from redis.asyncio import Redis
from sqlalchemy import func, insert, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import (
    DriftReport,
    Order,
    OutboxEvent,
    Payment,
    Product,
    Reservation,
    Sale,
    Tenant,
)
from app.db.redis import create_redis
from app.db.session import create_engine, create_sessionmaker
from app.services.ledger import create_inventory
from app.services.outbox import STREAM
from benchmark.chaos_stack import PORTS, REPOSITORY, ChaosStack

DATABASE_URL = (
    f"postgresql+asyncpg://flashguard:flashguard@127.0.0.1:{PORTS['POSTGRES_PORT']}/flashguard"
)
REDIS_URL = f"redis://127.0.0.1:{PORTS['REDIS_PORT']}/0"
APIS = [f"http://127.0.0.1:{PORTS[name]}" for name in ("API_PORT", "API_B_PORT")]
MOCK = f"http://127.0.0.1:{PORTS['MOCK_PAYMENT_PORT']}"
ADMIN = {"X-Admin-Token": "dev-admin-token"}

UNITS = 60
BUYERS = 150
ARRIVE_WITHIN_S = 6.0
FAULT_AFTER_S = 2.0
SETTLE_WITHIN_S = 90.0
PROBE_UNITS = 100_000

# The reconciler keeps its normal 5 s rounds, because they are part of the recovery time. Asking the
# provider normally begins after a minute; here sooner, or every run would take that much longer.
BASE = {
    "ENVIRONMENT": "dev",
    "PAYMENT_PROVIDER": "mock",
    "RECONCILE_INTERVAL_MS": "5000",
    "PAYMENT_CHECK_AFTER_S": "3",
    "PAYMENT_CHECK_INTERVAL_MS": "1000",
}


@dataclass(frozen=True)
class Scenario:
    id: str
    title: str
    fault: Callable[["Bench"], Awaitable[None]]
    strategies: tuple[str, ...] = ("redis_lua", "atomic")
    settings: dict[str, str] = field(default_factory=dict)
    hold_ttl_s: int = 300
    expected_repairs: frozenset[str] = frozenset()


@dataclass
class Promises:
    """What buyers were told."""

    held: set[str] = field(default_factory=set)  # reserved, and then nothing
    released: set[str] = field(default_factory=set)
    paying: set[str] = field(default_factory=set)  # the provider accepted the money
    given_up: set[str] = field(default_factory=set)  # began to pay, without success
    answers: Counter[str] = field(default_factory=Counter)


@dataclass
class Result:
    scenario: str
    strategy: str
    ok: bool
    problems: list[str]
    drift: list[dict[str, Any]]  # of the sale and of the probe sale
    longest_gap_s: float  # without a successful reserve
    settled_after_s: float  # after the last buyer had finished and the fault was over
    max_waiting_events: int
    sold: int
    paid_late_or_refunded: int
    outbox_copies: int
    answers: dict[str, int]
    notes: dict[str, Any]


class Bench:
    """One run: a sale, its buyers, and a probe that notices when nothing can be sold."""

    def __init__(
        self,
        stack: ChaosStack,
        sessions: async_sessionmaker[AsyncSession],
        redis: Redis,
        scenario: Scenario,
        strategy: str,
    ) -> None:
        self.stack = stack
        self.sessions = sessions
        self.redis: Any = redis
        self.scenario = scenario
        self.strategy = strategy
        self.promises = Promises()
        self.notes: dict[str, Any] = {}
        self.http = httpx.AsyncClient(
            timeout=15, trust_env=False, limits=httpx.Limits(max_connections=400)
        )
        self.current_api = 0
        self.finished = False
        self.sold_at: list[float] = []
        self.max_waiting = 0

    # --- requests ---

    async def call(self, method: str, path: str, **kwargs: Any) -> httpx.Response | None:
        """To the API that answered last; None if it does not answer. Then the other one is next."""
        chosen = self.current_api
        try:
            return await self.http.request(method, APIS[chosen] + path, **kwargs)
        except httpx.HTTPError:
            if self.current_api == chosen:
                self.current_api = 1 - chosen
            return None

    async def admin(self, method: str, path: str) -> Any:
        """A container that was started a moment ago may not answer yet."""
        for _ in range(100):
            response = await self.call(method, path, headers=ADMIN)
            if response is not None and response.status_code < 500:
                response.raise_for_status()
                return response.json() if response.content else None
            await asyncio.sleep(0.2)
        raise RuntimeError(f"no answer to {method} {path}")

    async def until_final(self, method: str, path: str, buyer: str, **body: Any) -> httpx.Response:
        """Repeat with the same key until there is an answer that repeating will not change."""
        headers = {"X-Customer-Id": buyer, "Idempotency-Key": f"{method}-{path}-{buyer}"[-200:]}
        async with asyncio.timeout(SETTLE_WITHIN_S):
            while True:
                response = await self.call(method, path, headers=headers, **body)
                code = "no answer" if response is None else str(response.status_code)
                if response is not None and response.status_code >= 400:
                    code = response.json().get("code", code)
                self.promises.answers[f"{method} {path.rsplit('/', 1)[-1][:12]} {code}"
                                      if method == "POST" else f"DELETE {code}"] += 1  # fmt: skip
                if (
                    response is not None
                    and response.status_code < 500
                    and code
                    not in (
                        "REQUEST_IN_PROGRESS",
                        "RESERVATION_CONFLICT",
                    )
                ):
                    return response
                await asyncio.sleep(0.1 + random.random() * 0.2)

    async def buyer(self, sale_id: uuid.UUID, number: int) -> None:
        rng = random.Random(number)
        await asyncio.sleep(rng.random() * ARRIVE_WITHIN_S)
        me = f"buyer-{number}"
        path = f"/v1/sales/{sale_id}/reservations"
        response = await self.until_final("POST", path, me, json={"quantity": 1})
        if response.status_code != 201:
            return
        hold_id = str(response.json()["id"])
        choice = rng.random()
        if choice < 0.2:
            released = await self.until_final("DELETE", f"/v1/reservations/{hold_id}", me)
            (self.promises.released if released.is_success else self.promises.held).add(hold_id)
        elif choice < 0.4:
            self.promises.held.add(hold_id)
        else:
            await asyncio.sleep(rng.random())
            await self.pay(hold_id, me)

    async def pay(self, hold_id: str, me: str) -> None:
        started = await self.until_final("POST", f"/v1/reservations/{hold_id}/checkout", me)
        if started.status_code != 201:
            self.promises.given_up.add(hold_id)
            return
        order = started.json()["provider_order_id"]
        for _ in range(4):  # a failed attempt may be repeated
            paid = await self.http.post(f"{MOCK}/orders/{order}/pay")
            if paid.json().get("status") == "captured":
                self.promises.paying.add(hold_id)
                return
            await asyncio.sleep(0.2)
        self.promises.given_up.add(hold_id)

    async def probe(self, sale_id: uuid.UUID) -> None:
        """Buys from a sale that never runs out, all the time."""
        number = 0
        while not self.finished:
            number += 1
            buyer = f"probe-{number}"
            headers = {"X-Customer-Id": buyer, "Idempotency-Key": buyer}
            path = f"/v1/sales/{sale_id}/reservations"
            answer = await self.call("POST", path, json={"quantity": 1}, headers=headers)
            if answer is not None and answer.status_code == 201:
                self.sold_at.append(time.monotonic())
            await asyncio.sleep(0.05)

    async def watch_stream(self) -> None:
        while not self.finished:
            try:
                self.max_waiting = max(self.max_waiting, await self.redis.xlen("fg:events"))
            except Exception:  # Redis is one of the things that get killed
                self.notes["redis_unreachable"] = True
            await asyncio.sleep(0.2)

    # --- the database ---

    async def new_sale(self, units: int, hold_ttl_s: int) -> uuid.UUID:
        sale_id, tenant_id, product_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        now = datetime.now(UTC)
        async with self.sessions() as session, session.begin():
            await session.execute(
                insert(Tenant).values(
                    id=tenant_id, name="Chaos", api_key_hash=tenant_id.hex, rate_limit_per_sec=1000
                )
            )
            await session.execute(
                insert(Product).values(
                    id=product_id, tenant_id=tenant_id, sku="C", name="Chaos", price_paise=1000
                )
            )
            await session.execute(
                insert(Sale).values(
                    id=sale_id,
                    tenant_id=tenant_id,
                    product_id=product_id,
                    total_units=units,
                    per_customer_limit=1,
                    hold_ttl_seconds=hold_ttl_s,
                    status="LIVE",
                    starts_at=now - timedelta(minutes=1),
                    ends_at=now + timedelta(hours=6),
                )
            )
            await create_inventory(session, sale_id=sale_id, tenant_id=tenant_id, units=units)
        # Puts the stock into Redis, if that is where the strategy keeps it.
        await self.admin("POST", f"/admin/sales/{sale_id}/reset")
        return sale_id

    async def drift_of(self, sale_id: uuid.UUID, name: str) -> list[dict[str, Any]]:
        async with self.sessions() as session:
            rows = await session.execute(
                select(DriftReport.kind, DriftReport.action, DriftReport.details)
                .where(DriftReport.sale_id == sale_id)
                .order_by(DriftReport.id)
            )
            return [
                {"sale": name, "kind": kind, "action": action, "details": details}
                for kind, action, details in rows
            ]

    async def problems(self, sale_id: uuid.UUID) -> list[str]:
        """Empty once everything has recovered."""
        report = await self.admin("GET", f"/admin/sales/{sale_id}/invariants")
        found = [
            f"{check['id']}: {check['detail']}"
            for check in report["checks"]
            if check["status"] == "fail"
        ]
        if report["drift"]["paused"]:
            found.append("the sale is paused")
        if report["snapshot"]["interrupted_payments"]:
            found.append("a payment is not finished")

        async with self.sessions() as session:
            rows = await session.execute(
                select(Reservation.id, Reservation.status).where(Reservation.sale_id == sale_id)
            )
            status = {str(id_): state for id_, state in rows}
            orders = {
                str(id_): (order_status, reservation)
                for id_, order_status, reservation in await session.execute(
                    select(Order.provider_order_id, Order.status, Order.reservation_id).where(
                        Order.sale_id == sale_id
                    )
                )
            }
            known = set(
                await session.scalars(
                    select(Payment.provider_payment_id).where(
                        Payment.status.in_(["CAPTURED", "REFUND_REQUIRED"])
                    )
                )
            )
            unpublished = await session.scalar(
                select(func.count()).where(OutboxEvent.published_at.is_(None))
            )
            events = set(
                await session.scalars(
                    select(OutboxEvent.id).where(
                        OutboxEvent.aggregate_id.in_(
                            select(Order.id).where(Order.sale_id == sale_id)
                        )
                    )
                )
            )
        mine = self.promises
        everyone = mine.held | mine.released | mine.paying | mine.given_up
        if missing := everyone - set(status):
            found.append(f"{len(missing)} reservations with a 201 do not exist")
        for id_ in mine.released & set(status):
            if status[id_] not in ("RELEASED", "EXPIRED"):
                found.append(f"released, but {status[id_]}")
        short = self.scenario.hold_ttl_s < 60
        for id_ in mine.held & set(status):
            if status[id_] != ("EXPIRED" if short else "HELD"):
                found.append(f"held, but {status[id_]}")
        unpaid = {
            order
            for order, (state, _) in orders.items()
            if state not in ("PAID", "REFUND_REQUIRED")
        }
        stats = (await self.http.get(f"{MOCK}/stats")).json()
        if stats["pending_webhooks"]:
            found.append(f"{stats['pending_webhooks']} webhooks still under way")
        if lost := set(stats["captured"]) - known:
            found.append(f"{len(lost)} captured payments are unknown to us")
        # Those who paid have a paid order. Without a short hold nobody may be refunded.
        states = Counter(state for state, _ in orders.values())
        settled = states["PAID"] + states["REFUND_REQUIRED"]
        if settled < len(mine.paying):
            found.append(f"{len(mine.paying)} buyers paid, {settled} orders are settled")
        if states["REFUND_REQUIRED"] and not short:
            found.append(f"{states['REFUND_REQUIRED']} refunds for buyers who paid in time")
        self.notes["orders"] = dict(states)
        self.notes["unpaid_orders"] = len(unpaid)
        self.notes["lost_webhooks"] = stats["lost_webhooks"]
        if unpublished:
            found.append(f"{unpublished} outbox events are not published")
        published = Counter(
            int(fields["event_id"]) for _, fields in await self.redis.xrange(STREAM)
        )
        # After C1b the older ones are gone: the stream is no archive, the table is.
        if self.scenario.id != "C1b" and (gone := events - set(published)):
            found.append(f"{len(gone)} outbox events never reached the stream")
        self.notes["outbox_copies"] = sum(published[id_] - 1 for id_ in events if published[id_])
        return found

    # --- the run ---

    async def run(self) -> Result:
        sale_id = await self.new_sale(UNITS, self.scenario.hold_ttl_s)
        probe_sale = await self.new_sale(PROBE_UNITS, 300)
        background = [asyncio.create_task(self.probe(probe_sale))]
        background.append(asyncio.create_task(self.watch_stream()))
        buyers = [asyncio.create_task(self.buyer(sale_id, n)) for n in range(BUYERS)]
        await asyncio.sleep(FAULT_AFTER_S)
        try:
            await self.scenario.fault(self)
            await asyncio.gather(*buyers)
            began = time.monotonic()
            while problems := await self.problems(sale_id):
                if time.monotonic() - began > SETTLE_WITHIN_S:
                    break
                await asyncio.sleep(0.25)
            settled = time.monotonic() - began
            for _ in range(200):  # the probe sees when a stopped sale is open again
                if self.sold_at and time.monotonic() - self.sold_at[-1] < 1:
                    break
                await asyncio.sleep(0.1)
            else:
                problems.append("the probe can no longer buy")
            [again] = await self.admin("POST", f"/admin/reconcile?sale_id={sale_id}")
            if (outcome := again["outcome"]) != "OK":
                problems.append(f"a last look by the reconciler found something: {outcome}")
        finally:
            self.finished = True
            await asyncio.gather(*background)
            for task in buyers:
                task.cancel()
            await asyncio.gather(*buyers, return_exceptions=True)
            await self.http.aclose()

        drift = await self.drift_of(sale_id, "sale") + await self.drift_of(probe_sale, "probe")
        found = {f"{report['kind']} {report['action']}" for report in drift}
        if found != self.scenario.expected_repairs:
            problems.append(f"drift {found}, expected {set(self.scenario.expected_repairs)}")
        orders = self.notes.pop("orders", {})
        gaps = [b - a for a, b in zip(self.sold_at, self.sold_at[1:], strict=False)]
        return Result(
            scenario=self.scenario.id,
            strategy=self.strategy,
            ok=not problems,
            problems=problems,
            drift=drift,
            longest_gap_s=round(max(gaps, default=0), 2),
            settled_after_s=round(settled, 2),
            max_waiting_events=self.max_waiting,
            sold=orders.get("PAID", 0),
            paid_late_or_refunded=orders.get("REFUND_REQUIRED", 0),
            outbox_copies=self.notes.pop("outbox_copies", 0),
            answers=dict(sorted(self.promises.answers.items())),
            notes=self.notes,
        )


# --- the faults; each returns when the broken part runs again ---


def kill_for(service: str, seconds: float) -> Callable[[Bench], Awaitable[None]]:
    async def fault(bench: Bench) -> None:
        await asyncio.to_thread(bench.stack.kill, service)
        await asyncio.sleep(seconds)
        await asyncio.to_thread(bench.stack.start, service)

    return fault


async def lose_redis(bench: Bench) -> None:
    await asyncio.to_thread(bench.stack.kill, "redis")
    await asyncio.to_thread(bench.stack.delete_redis_data)
    await asyncio.sleep(1)
    await asyncio.to_thread(bench.stack.start, "redis")


async def kill_the_relay_again_and_again(bench: Bench) -> None:
    for _ in range(5):
        await asyncio.to_thread(bench.stack.kill, "outbox_relay")
        await asyncio.sleep(0.3)
        await asyncio.to_thread(bench.stack.start, "outbox_relay")
        await asyncio.sleep(0.7 + random.random())


async def nothing(_: Bench) -> None:
    """The provider's behaviour is the fault."""


REDIS_ONLY = ("redis_lua",)
SCENARIOS = [
    Scenario("C1", "kill Redis, start it after 5 s", kill_for("redis", 5), REDIS_ONLY),
    Scenario(
        "C1b",
        "kill Redis and delete its data",
        lose_redis,
        REDIS_ONLY,
        expected_repairs=frozenset({"STOCK_MISSING REPAIRED"}),
    ),
    Scenario(
        "C2",
        "kill stream_persister, start it after 10 s",
        kill_for("stream_persister", 10),
        REDIS_ONLY,
    ),
    Scenario("C3", "kill one of two API containers, start it after 10 s", kill_for("api", 10)),
    Scenario(
        "C5",
        "kill expiry_worker for 8 s while holds expire",
        kill_for("expiry_worker", 8),
        hold_ttl_s=3,
    ),
    Scenario(
        "C7",
        "kill outbox_relay five times while it publishes",
        kill_the_relay_again_and_again,
        settings={"OUTBOX_INTERVAL_MS": "10", "OUTBOX_BATCH_SIZE": "1"},
    ),
    Scenario(
        "C4",
        "provider: 30% failures, 20% duplicates, half the webhooks after the hold's end",
        nothing,
        settings={
            "MOCK_FAILURE_RATE": "0.3",
            "MOCK_DUPLICATE_RATE": "0.2",
            "MOCK_DELAY_RATE": "0.5",
            "MOCK_DELAY_MS": "6000",
        },
        hold_ttl_s=4,
    ),
    Scenario(
        "C6",
        "provider: 40% of the webhooks are never sent",
        nothing,
        settings={"MOCK_LOSE_RATE": "0.4"},
        hold_ttl_s=4,
    ),
]


async def run_all(args: argparse.Namespace) -> list[Result]:
    chosen = [s for s in SCENARIOS if not args.scenarios or s.id in args.scenarios]
    stack = ChaosStack()
    engine = create_engine(DATABASE_URL, pool_size=5)
    sessions = create_sessionmaker(engine, every_merchant=True)
    results = []
    migrated = False
    try:
        for strategy in args.strategy:
            for scenario in chosen:
                if strategy not in scenario.strategies:
                    continue
                settings = {"INVENTORY_STRATEGY": strategy, **BASE, **scenario.settings}
                await asyncio.to_thread(stack.up, settings)
                if not migrated:
                    migrate()
                    migrated = True
                for _ in range(args.repeat):
                    redis = create_redis(REDIS_URL)
                    result = await Bench(stack, sessions, redis, scenario, strategy).run()
                    await redis.aclose()
                    results.append(result)
                    show(result)
                    save(results, args.started)
    finally:
        await engine.dispose()
        if args.keep:
            sys.stdout.write("The stack is still running (--keep).\n")
        else:
            await asyncio.to_thread(stack.down)
    return results


def migrate() -> None:
    subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env={"PATH": os.environ["PATH"], "DATABASE_URL": DATABASE_URL},
        cwd=REPOSITORY,
        check=True,
        capture_output=True,
    )


def show(result: Result) -> None:
    drift = Counter(f"{r['sale']}: {r['kind']} {r['action']}" for r in result.drift)
    sys.stdout.write(
        f"{result.scenario:<4}{result.strategy:<10}{'PASS' if result.ok else 'FAIL'}"
        f"  longest gap {result.longest_gap_s:>5} s  settled after {result.settled_after_s:>5} s"
        f"  events waiting {result.max_waiting_events:>4}  paid {result.sold:>2}"
        f"  refunds {result.paid_late_or_refunded:>2}  copies {result.outbox_copies}"
        f"  drift {dict(drift) or 'none'}\n"
    )
    for problem in result.problems:
        sys.stdout.write(f"    {problem}\n")
    sys.stdout.flush()


def save(results: list[Result], started: str) -> None:
    folder = REPOSITORY / "benchmark" / "results"
    folder.mkdir(exist_ok=True)
    body = json.dumps([asdict(result) for result in results], indent=1, default=str)
    (folder / f"chaos-{started}.json").write_text(body + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description="Break things during a sale.")
    ids = [scenario.id for scenario in SCENARIOS]
    parser.add_argument("scenarios", nargs="*", metavar="ID", help=f"of {', '.join(ids)}")
    parser.add_argument(
        "--strategy", nargs="+", default=["redis_lua", "atomic"], choices=["redis_lua", "atomic"]
    )
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    args = parser.parse_args()
    if unknown := set(args.scenarios) - set(ids):
        parser.error(f"unknown scenario: {', '.join(sorted(unknown))}")
    args.started = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    results = asyncio.run(run_all(args))
    failed = sum(not result.ok for result in results)
    sys.stdout.write(f"{len(results)} runs, {failed} failed\n")
    return 1 if failed or not results else 0


if __name__ == "__main__":
    sys.exit(main())
