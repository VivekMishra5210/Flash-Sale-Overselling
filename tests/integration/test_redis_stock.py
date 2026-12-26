"""The Lua scripts, directly against Redis."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from redis.asyncio import Redis

from app.strategies.redis_stock import (
    EVENTS,
    GROUP,
    Counters,
    EventStream,
    HoldStatus,
    RedisStock,
    ReserveOutcome,
    SaleStock,
)

KEEP_S = 3600
TTL_S = 300


@pytest.fixture
def stock(redis: Redis) -> RedisStock:
    return RedisStock(redis, KEEP_S)


async def open_sale(
    stock: RedisStock, *, units: int = 10, limit: int = 1, ttl_s: int = TTL_S, ends_in_s: int = 3600
) -> uuid.UUID:
    epoch = uuid.uuid4()
    ends_at = datetime.now(UTC) + timedelta(seconds=ends_in_s)
    assert await stock.create(
        epoch, SaleStock(uuid.uuid4(), uuid.uuid4(), units, limit, ttl_s, ends_at)
    )
    return epoch


async def reserve(
    stock: RedisStock, epoch: uuid.UUID, customer: str = "a", quantity: int = 1
) -> uuid.UUID:
    reservation_id = uuid.uuid4()
    answer = await stock.reserve(epoch, reservation_id, customer, quantity)
    assert answer.outcome is ReserveOutcome.NEW
    return reservation_id


async def make_overdue(redis: Redis, epoch: uuid.UUID, reservation_id: uuid.UUID) -> None:
    hold = f"fg:reservation:{reservation_id}"
    customer = await redis.hget(hold, "customer_id")
    await redis.hset(hold, "expires_at_ms", "1000")
    await redis.zadd(f"fg:{epoch}:holds", {str(reservation_id): 1000})
    await redis.zadd(f"fg:{epoch}:customer:{customer!s}", {str(reservation_id): 1000})


async def event_types(redis: Redis) -> list[str]:
    entries: Any = await redis.xrange(EVENTS)
    return [fields["type"] for _, fields in entries]


async def test_creating_a_sale_again_does_not_refill_it(stock: RedisStock) -> None:
    epoch = await open_sale(stock, units=5)
    await reserve(stock, epoch)
    again = SaleStock(uuid.uuid4(), uuid.uuid4(), 5, 1, TTL_S, datetime.now(UTC))
    assert await stock.create(epoch, again) is False
    assert await stock.counters(epoch) == Counters(4, 1, 0)


async def test_many_buyers_never_oversell(stock: RedisStock) -> None:
    epoch = await open_sale(stock, units=10)
    answers = await asyncio.gather(
        *(stock.reserve(epoch, uuid.uuid4(), f"c{i}", 1) for i in range(200))
    )
    outcomes = [answer.outcome for answer in answers]
    assert outcomes.count(ReserveOutcome.NEW) == 10
    assert outcomes.count(ReserveOutcome.SOLD_OUT) == 190
    assert await stock.counters(epoch) == Counters(0, 10, 0)
    assert await stock.sold_out(epoch) is True


async def test_repeating_a_reservation_takes_nothing_more(redis: Redis, stock: RedisStock) -> None:
    """The limit is high, so that only the reservation id can stop the repeats."""
    epoch = await open_sale(stock, limit=50)
    reservation_id = uuid.uuid4()
    answers = await asyncio.gather(
        *(stock.reserve(epoch, reservation_id, "a", 2) for _ in range(20))
    )
    assert [answer.outcome for answer in answers].count(ReserveOutcome.NEW) == 1
    assert len({answer.expires_at for answer in answers}) == 1
    # Still known, with its first deadline, however it ended.
    assert await stock.end_hold(epoch, reservation_id, HoldStatus.RELEASED) == (True, "RELEASED")
    late = await stock.reserve(epoch, reservation_id, "a", 2)
    assert (late.outcome, late.status) == (ReserveOutcome.KNOWN, HoldStatus.RELEASED)
    assert late.expires_at == answers[0].expires_at
    assert await stock.counters(epoch) == Counters(10, 0, 0)
    assert await event_types(redis) == ["RESERVED", "RELEASED"]


async def test_customer_limit_counts_held_and_sold_units(stock: RedisStock) -> None:
    epoch = await open_sale(stock, limit=3)
    sold, released = await reserve(stock, epoch, "a", 1), await reserve(stock, epoch, "a", 2)
    assert await stock.end_hold(epoch, sold, HoldStatus.SOLD) == (True, "SOLD")
    refused = await stock.reserve(epoch, uuid.uuid4(), "a", 1)
    assert refused.outcome is ReserveOutcome.CUSTOMER_LIMIT
    await stock.end_hold(epoch, released, HoldStatus.RELEASED)
    refused = await stock.reserve(epoch, uuid.uuid4(), "a", 3)
    assert refused.outcome is ReserveOutcome.CUSTOMER_LIMIT  # the sold unit still counts
    await reserve(stock, epoch, "a", 2)


async def test_refusals_change_nothing(redis: Redis, stock: RedisStock) -> None:
    epoch = await open_sale(stock, units=2, limit=1)
    await reserve(stock, epoch, "a")
    before = await event_types(redis)
    for customer, quantity, expected in (
        ("a", 1, ReserveOutcome.CUSTOMER_LIMIT),
        ("b", 2, ReserveOutcome.SOLD_OUT),
    ):
        reservation_id = uuid.uuid4()
        answer = await stock.reserve(epoch, reservation_id, customer, quantity)
        assert answer.outcome is expected
        assert await stock.find(reservation_id) is None
    assert await stock.counters(epoch) == Counters(1, 1, 0)
    assert await event_types(redis) == before
    ended = await open_sale(stock, ends_in_s=-1)
    assert (await stock.reserve(ended, uuid.uuid4(), "a", 1)).outcome is ReserveOutcome.ENDED


async def test_a_missing_sale_is_neither_sold_out_nor_refilled(
    redis: Redis, stock: RedisStock
) -> None:
    epoch = uuid.uuid4()
    answer = await stock.reserve(epoch, uuid.uuid4(), "a", 1)
    assert answer.outcome is ReserveOutcome.MISSING
    assert await stock.sold_out(epoch) is None
    assert await stock.counters(epoch) is None
    assert await redis.dbsize() == 0
    assert await stock.end_hold(epoch, uuid.uuid4(), HoldStatus.SOLD) == (False, None)


async def test_a_hold_ends_once_whatever_comes_first(redis: Redis, stock: RedisStock) -> None:
    epoch = await open_sale(stock, units=20, limit=20)
    for _ in range(20):
        hold = await reserve(stock, epoch)
        results = await asyncio.gather(
            *(
                stock.end_hold(epoch, hold, status)
                for status in (HoldStatus.SOLD, HoldStatus.RELEASED, HoldStatus.SOLD)
            )
        )
        assert [changed for changed, _ in results].count(True) == 1
        assert len({status for _, status in results}) == 1  # the losers are told who won
    counters = await stock.counters(epoch)
    assert counters is not None
    assert counters.held == 0
    assert counters.available + counters.sold == 20


async def test_payment_needs_a_live_hold_and_expiry_an_overdue_one(
    redis: Redis, stock: RedisStock
) -> None:
    epoch = await open_sale(stock, units=1)
    live = await reserve(stock, epoch)
    assert await stock.end_hold(epoch, live, HoldStatus.EXPIRED) == (False, "HELD")
    assert await stock.due_holds(epoch, 10) == []
    await make_overdue(redis, epoch, live)
    assert await stock.end_hold(epoch, live, HoldStatus.SOLD) == (False, "HELD")
    assert await stock.end_hold(epoch, live, HoldStatus.RELEASED) == (False, "HELD")
    assert await stock.due_holds(epoch, 10) == [live]
    assert await stock.customer_due_holds(epoch, "a") == [live]
    assert len(await stock.sales_with_due_holds()) == 1
    assert await stock.end_hold(epoch, live, HoldStatus.EXPIRED) == (True, "EXPIRED")
    assert await stock.sales_with_due_holds() == []
    assert await stock.counters(epoch) == Counters(1, 0, 0)
    assert await stock.sold_out(epoch) is False
    await reserve(stock, epoch)  # the same customer: their limit is free again


async def test_payment_and_expiry_around_the_deadline_have_one_winner(stock: RedisStock) -> None:
    """Real time, not a moved deadline. If the clock of the machine jumps, one side may win every
    hold; that shows nothing about the race, so another round follows."""
    for _ in range(5):
        if 0 < await end_around_the_deadline(stock) < 40:
            return
    pytest.fail("payments and deadlines never overlapped")


async def end_around_the_deadline(stock: RedisStock) -> int:
    """Payment and expiry both keep trying while the deadline passes. Returns how many were paid."""
    epoch = await open_sale(stock, units=40, limit=40, ttl_s=1)
    holds = [await reserve(stock, epoch) for _ in range(40)]

    async def keep_trying(hold: uuid.UUID, status: HoldStatus, delay_s: float) -> bool:
        await asyncio.sleep(delay_s)
        for _ in range(400):
            changed, now = await stock.end_hold(epoch, hold, status)
            if now is not HoldStatus.HELD:
                return changed
            await asyncio.sleep(0.001)
        return False

    first = await stock.find(holds[0])
    assert first is not None
    left = (first.expires_at - datetime.now(UTC)).total_seconds()
    wins = await asyncio.gather(
        *(
            keep_trying(hold, status, max(0.0, left + (i - 20) * 0.01 if paying else left - 0.05))
            for i, hold in enumerate(holds)
            for paying, status in ((True, HoldStatus.SOLD), (False, HoldStatus.EXPIRED))
        )
    )
    assert all(paid != expired for paid, expired in zip(wins[::2], wins[1::2], strict=True))
    paid = sum(wins[::2])
    assert await stock.counters(epoch) == Counters(40 - paid, 0, paid)
    return paid


async def test_a_paid_late_reservation_is_sold_in_one_step(redis: Redis, stock: RedisStock) -> None:
    epoch = await open_sale(stock, units=1)
    reservation_id = uuid.uuid4()
    first = await stock.reserve(epoch, reservation_id, "a", 1, sell=True)
    repeat = await stock.reserve(epoch, reservation_id, "a", 1, sell=True)
    assert (first.outcome, first.status) == (ReserveOutcome.NEW, HoldStatus.SOLD)
    assert (repeat.outcome, repeat.status) == (ReserveOutcome.KNOWN, HoldStatus.SOLD)
    assert await stock.counters(epoch) == Counters(0, 0, 1)
    assert await event_types(redis) == ["RESERVED", "SOLD"]


async def test_finished_reservations_outlive_the_sale(redis: Redis, stock: RedisStock) -> None:
    epoch = await open_sale(stock, ends_in_s=1000)
    hold = await reserve(stock, epoch)
    await stock.end_hold(epoch, hold, HoldStatus.RELEASED)
    keys = [key async for key in redis.scan_iter() if str(key) not in (EVENTS, "fg:epochs")]
    assert len(keys) == 2  # the sale and the reservation; the rest is empty and gone
    for key in keys:
        assert 1000 + KEEP_S - 60 < await redis.ttl(key) <= 1000 + KEEP_S


async def test_a_full_redis_refuses_buyers_but_takes_payments(
    redis: Redis, stock: RedisStock
) -> None:
    epoch = await open_sale(stock, limit=2)
    hold = await reserve(stock, epoch)
    await redis.config_set("maxmemory", 1)
    try:
        with pytest.raises(Exception, match="maxmemory"):
            await stock.reserve(epoch, uuid.uuid4(), "a", 1)
        assert await stock.end_hold(epoch, hold, HoldStatus.SOLD) == (True, "SOLD")
    finally:
        await redis.config_set("maxmemory", 0)


async def test_trimming_keeps_everything_that_is_not_acknowledged(
    redis: Redis, stock: RedisStock
) -> None:
    stream = EventStream(redis)
    epoch = await open_sale(stock, limit=10)
    assert await stream.waiting() == 0
    for _ in range(6):
        await reserve(stock, epoch)
    assert await stream.waiting() == 6  # also before the group exists
    await stream.create_group()
    await stream.create_group()  # harmless
    ids = [entry_id for entry_id, _ in await stream.read(4)]
    assert await stream.waiting() == 6

    # Out of order on purpose: the oldest entry is still needed, so nothing may go.
    await stream.acknowledge(ids[1:])
    assert await redis.xlen(EVENTS) == 6
    assert [entry_id for entry_id, _ in await stream.read(4)] == ids[:1]
    await stream.acknowledge(ids[:1])
    # The two that nobody has read are kept, and the last acknowledged one stays as the mark.
    assert await redis.xlen(EVENTS) == 3
    assert await stream.waiting() == 2
    rest = [entry_id for entry_id, _ in await stream.read(4)]
    assert len(rest) == 2
    await stream.acknowledge(rest)
    assert await stream.waiting() == 0
    assert (await redis.xpending(EVENTS, GROUP))["pending"] == 0
