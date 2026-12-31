"""Rebuilding a sale in Redis from what Postgres can prove (ADR-0006)."""

import asyncio
import contextlib
import random
import uuid
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, replace
from typing import Any

import pytest
from redis.exceptions import ResponseError
from sqlalchemy import insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import Settings
from app.db.models import (
    DriftKind,
    DriftReport,
    Inventory,
    InventoryLedger,
    LedgerEvent,
    Reservation,
    Sale,
)
from app.db.session import create_engine
from app.services import reconcile
from app.services.drift import Drift, compare_counters
from app.services.reconcile import Outcome, reconcile_redis_sale
from app.services.stream import persist_next
from app.strategies.redis_lua import RedisLuaStrategy
from app.strategies.redis_stock import RedisStock
from tests.concurrency.helpers import Sessions, attempt, report_for
from tests.concurrency.test_epoch_fence import epoch_of
from tests.integration.test_redis_lua import state
from tests.integration.test_redis_payments import (  # noqa: F401  (fixtures)
    CONFIRMED,
    Shop,
    crash_before_commit,
    shop,
)
from tests.payments import captured, order_state, send_webhook

Reconcile = Callable[..., Any]


@pytest.fixture
async def engine(settings: Settings) -> AsyncIterator[AsyncEngine]:
    engine = create_engine(settings.database_url, 10)
    yield engine
    await engine.dispose()


@pytest.fixture
def repair(
    engine: AsyncEngine,
    redis_lua: RedisLuaStrategy,
    shop: Shop,  # noqa: F811
) -> Reconcile:
    async def run(sale_id: uuid.UUID) -> Outcome:
        return await reconcile_redis_sale(engine, redis_lua, shop.provider, sale_id, thorough=True)

    return run


@dataclass(frozen=True)
class SaleRow:
    status: str
    paused: bool
    counters: tuple[int, int, int]


async def sale_row(sessions: Sessions, sale_id: uuid.UUID) -> SaleRow:
    async with sessions() as session:
        row = (
            await session.execute(
                select(Sale, Inventory)
                .join(Inventory, Inventory.sale_id == Sale.id)
                .where(Sale.id == sale_id)
            )
        ).one()
    stock = row.Inventory
    return SaleRow(
        row.Sale.status,
        row.Sale.stock_paused_at is not None,
        (stock.available, stock.held, stock.sold),
    )


async def ledger(sessions: Sessions, sale_id: uuid.UUID) -> list[tuple[Any, ...]]:
    async with sessions() as session:
        rows = await session.execute(
            select(
                InventoryLedger.id,
                InventoryLedger.event_type,
                InventoryLedger.delta_available,
                InventoryLedger.delta_held,
                InventoryLedger.delta_sold,
            )
            .where(InventoryLedger.sale_id == sale_id)
            .order_by(InventoryLedger.id)
        )
        return [tuple(row) for row in rows]


async def reports(sessions: Sessions, sale_id: uuid.UUID) -> list[tuple[str, str]]:
    async with sessions() as session:
        rows = await session.execute(
            select(DriftReport.kind, DriftReport.action)
            .where(DriftReport.sale_id == sale_id)
            .order_by(DriftReport.id)
        )
        return [(row.kind, row.action) for row in rows]


async def test_redis_loses_everything_and_every_promise_survives(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
) -> None:
    sale_id = await shop.sale(units=10)
    _, paid = await shop.order(sale_id, "paid")
    assert await send_webhook(shop.client, paid) == 204
    in_postgres, unpaid = await shop.order(sale_id, "in-postgres")
    overdue = await shop.hold(sale_id, "overdue")
    released = await shop.hold(sale_id, "released")
    await shop.run_workers(sale_id)
    await shop.let_hold_run_out(overdue)
    headers = {"X-Customer-Id": "released"}
    answer = await shop.client.delete(f"/v1/reservations/{released}", headers=headers)
    assert answer.status_code == 204  # the event is lost below, the promise is not
    only_its_key = await shop.hold(sale_id, "only-its-key")
    before = await ledger(shop.sessions, sale_id)

    await shop.redis.flushdb()
    assert await repair(sale_id) is Outcome.REPAIRED

    found = await state(shop.sessions, shop.strategy, sale_id)
    assert (found.available, found.held, found.sold) == (7, 2, 1)
    row = await sale_row(shop.sessions, sale_id)
    assert row == SaleRow("LIVE", False, (7, 2, 1))
    assert (await report_for(shop.sessions, sale_id)).ok
    after = await ledger(shop.sessions, sale_id)
    assert after[: len(before)] == before  # nothing was changed, only added
    added = [event for _, event, *_ in after[len(before) :]]
    assert sorted(added) == ["EXPIRED", "RELEASED", "RESERVED"]  # no ADJUSTED: all is explained
    assert await reports(shop.sessions, sale_id) == [("STOCK_MISSING", "REPAIRED")]
    assert await repair(sale_id) is Outcome.OK

    # The buyers go on as if nothing had happened.
    assert await send_webhook(shop.client, unpaid) == 204
    assert (await shop.checkout(only_its_key, "only-its-key")).status_code == 201
    assert (await shop.checkout(in_postgres, "in-postgres")).status_code == 409  # sold already
    assert (await shop.checkout(overdue, "overdue")).json()["code"] == "HOLD_EXPIRED"
    code = await attempt(shop.sessions, shop.strategy, sale_id, "paid")
    assert code == "CUSTOMER_LIMIT_REACHED"  # the limits were rebuilt too
    assert await attempt(shop.sessions, shop.strategy, sale_id, "released") == "RESERVED"
    assert (await report_for(shop.sessions, sale_id)).snapshot.oversold_units == 0


async def test_a_201_from_before_the_rebuild_cannot_be_saved_after_it(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The epoch is checked when the answer is saved. One unit: Lua gives it to `slow`, Redis is
    wiped and rebuilt, `fast` buys the unit from the new stock, and only then `slow` wants to save
    the 201."""
    sale_id = await shop.sale(units=1)
    reserved, go_on = asyncio.Event(), asyncio.Event()
    real = RedisLuaStrategy.require_open

    async def wait_first(self: RedisLuaStrategy, *args: Any) -> None:
        if not reserved.is_set():
            reserved.set()
            await go_on.wait()
        await real(self, *args)

    monkeypatch.setattr(RedisLuaStrategy, "require_open", wait_first)
    slow = asyncio.create_task(attempt(shop.sessions, shop.strategy, sale_id, "slow", key="slow"))
    async with asyncio.timeout(5):
        await reserved.wait()
    assert (await state(shop.sessions, shop.strategy, sale_id)).held == 1
    await shop.redis.flushdb()
    assert await repair(sale_id) is Outcome.REPAIRED
    assert await attempt(shop.sessions, shop.strategy, sale_id, "fast") == "RESERVED"
    go_on.set()
    assert await slow == "STOCK_UNAVAILABLE"
    assert await attempt(shop.sessions, shop.strategy, sale_id, "slow", key="slow") in (
        "IDEMPOTENCY_IN_PROGRESS",
        "SOLD_OUT",
    )
    await shop.run_workers(sale_id)
    report = await report_for(shop.sessions, sale_id)
    assert (report.snapshot.held, report.ok) == (1, True)


CRASHES = ["paused", "in the transaction", "after the commit", "between batches", "before resuming"]


@pytest.mark.parametrize("crash", CRASHES)
@pytest.mark.parametrize("redis_dies_too", [False, True])
async def test_a_crash_at_any_step_leaves_the_sale_paused_and_the_next_round_finishes(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
    crash_before_commit: Callable[[], None],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    crash: str,
    redis_dies_too: bool,
) -> None:
    sale_id = await shop.sale(units=5)
    _, order = await shop.order(sale_id, "sold-in-redis-only")
    crash_before_commit()
    assert await send_webhook(shop.client, order) >= 500
    await shop.hold(sale_id, "only-its-key")
    # Wrong counters, so there is something to repair, but Redis still knows what it has sold.
    epoch = await epoch_of(shop.sessions, sale_id)
    await shop.redis.hincrby(f"fg:{epoch}:sale", "available", 2)

    class Died(BaseException):
        """Not an Exception, so nothing can handle it, as with a killed process."""

    async def die(*_: Any, **__: Any) -> None:
        raise Died

    with monkeypatch.context() as patch:
        if crash == "paused":
            patch.setattr(reconcile, "_rebuild", die)
        elif crash == "in the transaction":
            patch.setattr(reconcile, "report", die)
        elif crash == "after the commit":
            patch.setattr(RedisStock, "delete", die)
        elif crash == "between batches":
            patch.setattr(RedisStock, "create", die)
        else:
            patch.setattr(reconcile, "resume", die)
        with pytest.raises(Died):
            await repair(sale_id)

    committed = crash not in ("paused", "in the transaction")
    assert (await sale_row(shop.sessions, sale_id)).paused
    assert await attempt(shop.sessions, shop.strategy, sale_id, "b") == "STOCK_UNAVAILABLE"
    assert await send_webhook(shop.client, order) == 503
    if redis_dies_too:
        await shop.redis.flushdb()

    finished = crash == "before resuming" and not redis_dies_too
    assert await repair(sale_id) is (Outcome.RESUMED if finished else Outcome.REPAIRED)
    # What only Redis knew is gone if Redis died before Postgres had it. The hold is still there.
    sold = 0 if redis_dies_too and not committed else 1
    found = await state(shop.sessions, shop.strategy, sale_id)
    assert (found.available, found.held, found.sold) == (3, 2 - sold, sold)
    assert (await sale_row(shop.sessions, sale_id)).counters == (3, 2 - sold, sold)
    assert await send_webhook(shop.client, order) == 204
    assert await order_state(shop.sessions, order) == CONFIRMED
    await shop.run_workers(sale_id)
    report = await report_for(shop.sessions, sale_id)
    assert report.ok, report.checks
    s = report.snapshot
    assert (s.available, s.held, s.sold) == (3, 1, 1)
    rows = await ledger(shop.sessions, sale_id)
    assert sum(event == LedgerEvent.SOLD for _, event, *_ in rows) == 1


async def test_only_one_reconciler_works_on_a_sale(
    shop: Shop,  # noqa: F811
    engine: AsyncEngine,
    repair: Reconcile,
) -> None:
    sale_id, other = await shop.sale(), await shop.sale()
    await shop.redis.flushdb()
    async with reconcile.only_reconciler(engine, sale_id) as first:
        assert first is not None
        assert await repair(sale_id) is Outcome.BUSY
        assert await repair(other) is Outcome.REPAIRED
    results = await asyncio.gather(*(repair(sale_id) for _ in range(5)))
    assert results.count(Outcome.REPAIRED) == 1
    assert set(results) <= {Outcome.REPAIRED, Outcome.BUSY, Outcome.OK}
    assert await reports(shop.sessions, sale_id) == [("STOCK_MISSING", "REPAIRED")]


async def test_the_lock_goes_back_with_the_connection(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
) -> None:
    """A pooled connection that kept it would shut out every other reconciler."""
    sale_id = await shop.sale()
    await shop.redis.flushdb()
    assert await repair(sale_id) is Outcome.REPAIRED
    async with shop.sessions() as session:
        left = await session.scalar(
            text(
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = :ours "
                "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
            ),
            {"ours": reconcile.RECONCILER_LOCK},
        )
    assert left == 0


async def test_the_persister_stands_still_during_a_check_and_a_rebuild(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Otherwise the check could miss entries that were trimmed a moment ago, and events of the old
    epoch could move the counters that the rebuild has just set."""
    sale_id = await shop.sale(units=5)
    await shop.hold(sale_id)  # one event is waiting
    epoch = await epoch_of(shop.sessions, sale_id)
    await shop.redis.hincrby(f"fg:{epoch}:sale", "available", 1)
    applied: list[int] = []

    def while_persisting(owner: Any, name: str) -> None:
        real = getattr(owner, name)

        async def run(*args: Any, **kwargs: Any) -> Any:
            async with shop.sessions() as session:
                applied.append(await persist_next(session, shop.strategy.stream, 100))
            return await real(*args, **kwargs)

        monkeypatch.setattr(owner, name, run)

    while_persisting(RedisStock, "snapshot")
    while_persisting(reconcile, "_promises_with_redis")
    assert await repair(sale_id) is Outcome.REPAIRED
    assert applied == [0, 0, 0, 0]  # two checks, the rebuild, the last check
    await shop.run_workers(sale_id)
    assert (await report_for(shop.sessions, sale_id)).ok


@pytest.mark.parametrize("step", ["_write_plan", "restore", "resume"])
async def test_a_replaced_reconciler_can_do_no_harm(
    shop: Shop,  # noqa: F811
    engine: AsyncEngine,
    repair: Reconcile,
    monkeypatch: pytest.MonkeyPatch,
    step: str,
) -> None:
    """Its connection breaks, so its lock is gone. Another one repairs the sale and buyers go on;
    then the first one wakes up in the middle of its work."""
    sale_id = await shop.sale(units=3)
    await shop.hold(sale_id, "a")
    await shop.redis.flushdb()
    owner: Any = RedisStock if step == "restore" else reconcile
    real = getattr(owner, step)
    first = True

    async def replaced(*args: Any, **kwargs: Any) -> Any:
        nonlocal first
        if first:
            first = False
            async with engine.connect() as connection:
                await connection.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_locks "
                        "WHERE locktype = 'advisory' AND classid = :ours AND objsubid = 2 "
                        "AND database = (SELECT oid FROM pg_database "
                        "                WHERE datname = current_database())"
                    ),
                    {"ours": reconcile.RECONCILER_LOCK},
                )
            outcome = Outcome.BUSY
            for _ in range(200):  # Postgres ends the connection a moment later
                outcome = await repair(sale_id)
                if outcome is not Outcome.BUSY:
                    break
                await asyncio.sleep(0.02)
            assert outcome in (Outcome.REPAIRED, Outcome.RESUMED)
            assert await attempt(shop.sessions, shop.strategy, sale_id, "b") == "RESERVED"
        return await real(*args, **kwargs)

    monkeypatch.setattr(owner, step, replaced)
    try:
        assert await repair(sale_id) is not Outcome.REPAIRED
    except Exception as exc:
        assert "connection" in str(exc).lower() or "terminat" in str(exc).lower(), exc
    assert not first
    found = await state(shop.sessions, shop.strategy, sale_id)
    assert (found.available, found.held) == (1, 2)
    assert await repair(sale_id) is Outcome.OK
    await shop.run_workers(sale_id)
    assert (await report_for(shop.sessions, sale_id)).ok


async def test_a_false_alarm_changes_nothing(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sale_id = await shop.sale(units=3)
    await shop.hold(sale_id)
    epoch, before = (
        await epoch_of(shop.sessions, sale_id),
        await ledger(shop.sessions, sale_id),
    )
    looks = 0

    async def wrong_at_first(*args: Any) -> Drift | None:
        nonlocal looks
        looks += 1
        return Drift(DriftKind.COUNTERS, {}) if looks == 1 else await compare_counters(*args)

    monkeypatch.setattr(reconcile, "compare_counters", wrong_at_first)
    assert await repair(sale_id) is Outcome.DISMISSED
    assert looks == 2
    assert await epoch_of(shop.sessions, sale_id) == epoch
    assert await ledger(shop.sessions, sale_id) == before
    assert not (await sale_row(shop.sessions, sale_id)).paused
    assert await reports(shop.sessions, sale_id) == [("COUNTERS", "DISMISSED")]


@pytest.mark.parametrize("late", [False, True])
async def test_what_redis_sold_stays_sold(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
    crash_before_commit: Callable[[], None],  # noqa: F811
    late: bool,
) -> None:
    """Postgres does not know of the sale, and the hold is over. Its unit must not come back."""
    sale_id = await shop.sale(units=1)
    hold_id, order = await shop.order(sale_id)
    if late:  # the unit then belongs to a new reservation that only Redis has
        await shop.let_hold_run_out(hold_id)
        await shop.run_workers(sale_id)
    crash_before_commit()
    assert await send_webhook(shop.client, order) >= 500
    await shop.let_hold_run_out(hold_id)
    epoch = await epoch_of(shop.sessions, sale_id)
    await shop.redis.hset(f"fg:{epoch}:sale", mapping={"available": 1, "sold": 0, "sold_out": 0})
    assert await repair(sale_id) is Outcome.REPAIRED
    assert await attempt(shop.sessions, shop.strategy, sale_id, "b") == "SOLD_OUT"
    assert (await sale_row(shop.sessions, sale_id)).status == "SOLD_OUT"
    assert await send_webhook(shop.client, order) == 204
    assert (await order_state(shop.sessions, order)).order == "PAID"
    await shop.assert_settled(sale_id, available=0, sold=1)


async def test_an_oversold_sale_stays_paused_until_there_is_room(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
) -> None:
    sale_id = await shop.sale(units=1)
    hold_id = await shop.hold(sale_id, "a")
    await shop.run_workers(sale_id)
    epoch = await epoch_of(shop.sessions, sale_id)
    await shop.redis.hset(f"fg:{epoch}:sale", mapping={"available": 1, "held": 0, "sold_out": 0})
    second = await shop.hold(sale_id, "b")  # Redis has sold the unit twice
    for _ in range(3):
        assert await repair(sale_id) is Outcome.REPORTED
        assert await attempt(shop.sessions, shop.strategy, sale_id, "c") == "STOCK_UNAVAILABLE"
    assert await reports(shop.sessions, sale_id) == [("OVERSOLD", "REPORTED")]
    assert (await sale_row(shop.sessions, sale_id)).paused
    await shop.let_hold_run_out(hold_id)
    assert await repair(sale_id) is Outcome.REPAIRED
    assert (await shop.checkout(second, "b")).status_code == 201
    found = await state(shop.sessions, shop.strategy, sale_id)
    assert (found.available, found.held, found.sold) == (0, 1, 0)


async def test_what_the_ledger_cannot_explain_becomes_one_adjusted_row(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
) -> None:
    sale_id = await shop.sale(units=5)
    await shop.hold(sale_id)
    await shop.run_workers(sale_id)
    async with shop.sessions() as session, session.begin():
        damage = {"delta_available": 2, "delta_held": 0, "delta_sold": 0}
        tenant_id = await session.scalar(select(Sale.tenant_id).where(Sale.id == sale_id))
        await session.execute(
            insert(InventoryLedger).values(
                tenant_id=tenant_id, sale_id=sale_id, event_type="ADJUSTED", **damage
            )
        )
        await session.execute(
            update(Inventory).where(Inventory.sale_id == sale_id).values(available=5)
        )
    before = await ledger(shop.sessions, sale_id)
    assert await repair(sale_id) is Outcome.REPAIRED
    after = await ledger(shop.sessions, sale_id)
    assert after[:-1] == before
    assert after[-1][1:] == ("ADJUSTED", -2, 0, 0)
    assert (await report_for(shop.sessions, sale_id)).ok


async def test_redis_wiped_again_and_again_during_a_busy_sale(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
) -> None:
    """Buyers reserve, pay and release while Redis loses everything three times and the reconciler
    and the persister do their work. Whoever got an answer must find it still true at the end."""
    units = 30
    sale_id = await shop.sale(units=units)
    busy = True
    held: dict[str, str] = {}
    paid: list[str] = []
    released: list[str] = []

    async def until_done(send: Callable[[], Any], ok: tuple[int, ...]) -> Any:
        for _ in range(400):
            answer = await send()
            code = answer if isinstance(answer, int) else answer.status_code
            if code in ok:
                return answer
            assert code in (409, 503), answer.text if code != answer else code
            await asyncio.sleep(0.02)
        raise TimeoutError

    async def buyer(number: int) -> None:
        rng = random.Random(number)
        await asyncio.sleep(rng.random() * 1.5)
        me = f"c{number}"
        headers = {"X-Customer-Id": me, "Idempotency-Key": f"k{number}"}
        for _ in range(400):
            answer = await shop.client.post(
                f"/v1/sales/{sale_id}/reservations", json={"quantity": 1}, headers=headers
            )
            if answer.status_code == 201 or answer.json()["code"] == "SOLD_OUT":
                break
            await asyncio.sleep(0.02)
        else:
            raise TimeoutError
        if answer.status_code != 201:
            return
        hold_id = str(answer.json()["id"])
        choice = rng.random()
        if choice < 0.4:
            order = await until_done(
                lambda: shop.client.post(
                    f"/v1/reservations/{hold_id}/checkout",
                    headers={**headers, "Idempotency-Key": f"c{number}"},
                ),
                (201,),
            )
            provider_order = order.json()["provider_order_id"]
            payment = f"pay_{hold_id}"
            await until_done(
                lambda: send_webhook(shop.client, provider_order, payment_id=payment), (204,)
            )
            paid.append(hold_id)
        elif choice < 0.7:
            await until_done(
                lambda: shop.client.delete(f"/v1/reservations/{hold_id}", headers=headers), (204,)
            )
            released.append(hold_id)
        else:
            held[me] = hold_id

    async def workers() -> None:
        while busy:
            # Wiped between reading and acknowledging: run_loop logs that and goes on.
            with contextlib.suppress(ResponseError):
                await shop.run_workers(sale_id)
            await asyncio.sleep(0.01)

    async def reconciler() -> None:
        while busy:
            assert await repair(sale_id) is not Outcome.REPORTED
            await asyncio.sleep(0.03)

    async def disaster() -> None:
        for wipes in range(1, 4):
            await asyncio.sleep(0.3)
            await shop.redis.flushdb()
            for _ in range(500):  # until this one is repaired
                if len(await reports(shop.sessions, sale_id)) >= wipes:
                    break
                await asyncio.sleep(0.02)

    # In-progress leases of interrupted requests would make retries wait 30 s.
    others = [asyncio.create_task(job()) for job in (workers, reconciler, disaster)]
    async with asyncio.timeout(50):
        await asyncio.gather(*(buyer(n) for n in range(70)))
        await others[2]
    busy = False
    await asyncio.gather(*others)
    await repair(sale_id)
    await shop.run_workers(sale_id)
    assert await repair(sale_id) is Outcome.OK

    assert len(paid) > 3 and len(released) > 3 and len(held) > 3
    async with shop.sessions() as session:
        rows = await session.execute(
            select(Reservation.id, Reservation.status).where(Reservation.sale_id == sale_id)
        )
        status = {str(id_): status for id_, status in rows}
    assert {status[id_] for id_ in paid} == {"CONFIRMED"}
    assert {status[id_] for id_ in released} == {"RELEASED"}
    assert {status[id_] for id_ in held.values()} == {"HELD"}
    report = await report_for(shop.sessions, sale_id)
    assert report.ok, report.checks
    assert report.snapshot.sold == len(paid)
    repaired = await reports(shop.sessions, sale_id)
    assert repaired.count(("STOCK_MISSING", "REPAIRED")) >= 3


@pytest.mark.parametrize("case", ["in time", "overdue", "overdue and sold out", "wrong amount"])
async def test_the_provider_is_asked_what_was_paid(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
    crash_before_commit: Callable[[], None],  # noqa: F811
    case: str,
) -> None:
    """Redis sold the unit and lost that, Postgres did not commit. Only the provider knows."""
    sale_id = await shop.sale(units=2)
    hold_id, order = await shop.order(sale_id)
    payment = captured(order)
    crash_before_commit()
    assert await send_webhook(shop.client, order, payment_id=payment.payment_id) >= 500
    if case.startswith("overdue"):
        await shop.let_hold_run_out(hold_id)
    if case == "overdue and sold out":
        for buyer in ("b", "c"):  # as if the unit had come back and been sold again
            epoch = await epoch_of(shop.sessions, sale_id)
            await shop.redis.hset(f"fg:{epoch}:sale", mapping={"available": 1, "sold_out": 0})
            await shop.hold(sale_id, buyer)
    if case == "wrong amount":
        payment = replace(payment, amount_paise=1)
    shop.provider.paid[order] = [payment]
    await shop.redis.flushdb()
    assert await repair(sale_id) is Outcome.REPAIRED
    assert shop.provider.asked == [order]
    found = await state(shop.sessions, shop.strategy, sale_id)
    assert (found.available, found.held, found.sold) == {
        "in time": (1, 0, 1),
        "overdue": (1, 0, 1),
        "overdue and sold out": (0, 2, 0),
        "wrong amount": (1, 1, 0),
    }[case]
    assert await send_webhook(shop.client, order, payment_id=payment.payment_id) == 204
    expected = "REFUND_REQUIRED" if case == "overdue and sold out" else "PAID"
    assert (await order_state(shop.sessions, order)).order == expected
    await shop.run_workers(sale_id)
    assert (await report_for(shop.sessions, sale_id)).ok


async def test_a_silent_provider_does_not_keep_the_sale_paused(
    shop: Shop,  # noqa: F811
    repair: Reconcile,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sale_id = await shop.sale(units=2)
    await shop.order(sale_id)
    shop.provider.during = asyncio.Event().wait  # never answers
    monkeypatch.setattr(reconcile, "PROVIDER_ANSWERS_WITHIN_S", 0.1)
    await shop.redis.flushdb()
    async with asyncio.timeout(5):
        assert await repair(sale_id) is Outcome.REPAIRED
    assert (await state(shop.sessions, shop.strategy, sale_id)).held == 1
