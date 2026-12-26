"""Joining and polling a waiting room, on real Redis. Admission itself: test_admitter.py."""

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from httpx import AsyncClient
from redis.asyncio import Redis
from sqlalchemy import event
from sqlalchemy.engine import Engine

from app.config import Settings
from app.services.waiting_room import PAUSE_AFTER_LOSS, WaitingRoom, queue_keys
from tests.conftest import ClientFactory, SaleFactory
from tests.integration.test_reservations import assert_problem


@pytest.fixture
async def shop(
    redis: Redis, with_queue: Settings, client_factory: ClientFactory
) -> AsyncIterator[AsyncClient]:
    async with client_factory(with_queue) as client:
        yield client


async def join(client: AsyncClient, sale_id: uuid.UUID, customer: str) -> dict[str, Any]:
    answer = await client.post(f"/v1/sales/{sale_id}/queue", headers={"X-Customer-Id": customer})
    assert answer.status_code == 201, answer.text
    return dict(answer.json())


async def poll(
    client: AsyncClient, sale_id: uuid.UUID, customer: str, ticket: str
) -> dict[str, Any]:
    answer = await client.get(
        f"/v1/sales/{sale_id}/queue/{ticket}", headers={"X-Customer-Id": customer}
    )
    assert answer.status_code == 200, answer.text
    return dict(answer.json())


async def order(redis: Redis, sale_id: uuid.UUID) -> list[str]:
    return [str(name) for name in await redis.zrange(queue_keys(sale_id)[1], 0, -1)]


async def test_after_the_start_first_come_first_served(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1)
    await WaitingRoom(redis, None, 1).open(sale_id, datetime.now(UTC) + timedelta(hours=1))
    tickets = {name: await join(shop, sale_id, name) for name in "zya"}
    assert [ticket["position"] for ticket in tickets.values()] == [1, 2, 3]
    again = await join(shop, sale_id, "z")
    assert (again["ticket_id"], again["position"]) == (tickets["z"]["ticket_id"], 1)
    polled = await poll(shop, sale_id, "a", tickets["a"]["ticket_id"])
    assert (polled["status"], polled["position"]) == ("WAITING", 3)
    assert 2000 <= polled["poll_after_ms"] <= 3100


async def test_one_customer_has_one_place(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    for starts_in_s in (-60, 600):
        sale_id = await make_sale(admit_rate=1, starts_in_s=starts_in_s)
        answers = await asyncio.gather(*(join(shop, sale_id, "c") for _ in range(100)))
        assert len({answer["ticket_id"] for answer in answers}) == 1
        assert await order(redis, sale_id) == ["c"]


async def test_before_the_start_the_order_is_random_and_joining_again_changes_nothing(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1, starts_in_s=600)
    names = [f"c{i:03}" for i in range(200)]
    tickets = {name: await join(shop, sale_id, name) for name in names}
    places = await order(redis, sale_id)
    assert sorted(places) == names
    # Neither first come first served nor sorted by name.
    assert sum(a == b for a, b in zip(places, names, strict=True)) < 20
    for name in reversed(names):
        assert (await join(shop, sale_id, name))["ticket_id"] == tickets[name]["ticket_id"]
    assert await order(redis, sale_id) == places
    # Nobody is told a place yet, not even through the time of the next poll.
    first = await poll(shop, sale_id, places[0], tickets[places[0]]["ticket_id"])
    assert "position" not in first
    assert 24_000 <= first["poll_after_ms"] <= 30_000


async def test_whoever_came_before_the_start_is_ahead_of_everybody_else(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1, starts_in_s=1.0)
    early = [f"early{i}" for i in range(20)]
    for name in early:
        await join(shop, sale_id, name)
    await asyncio.sleep(1.1)
    for i in range(5):
        await join(shop, sale_id, f"late{i}")
    places = await order(redis, sale_id)
    assert sorted(places[:20]) == sorted(early)
    assert places[20:] == [f"late{i}" for i in range(5)]


async def test_tickets_bring_every_place_back_after_redis_lost_the_queue(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1, starts_in_s=1.0)
    tickets = {f"early{i}": (await join(shop, sale_id, f"early{i}"))["ticket_id"] for i in range(9)}
    await asyncio.sleep(1.1)
    for i in range(9):
        tickets[f"late{i}"] = (await join(shop, sale_id, f"late{i}"))["ticket_id"]
    before = await order(redis, sale_id)

    await redis.flushdb()
    # They come back in another order, and new buyers come in between.
    for i, (name, ticket) in enumerate(reversed(tickets.items())):
        await join(shop, sale_id, f"new{i}")
        assert (await poll(shop, sale_id, name, ticket))["status"] == "WAITING"
    after = await order(redis, sale_id)
    assert after[:18] == before
    assert after[18:] == [f"new{i}" for i in range(18)]

    # Nobody may be admitted before everybody had the time to come back.
    queue, waiting, _ = queue_keys(sale_id)
    seconds, _ = await redis.time()
    resume_at = int(await redis.hget(queue, "resume_at") or 0) / 1000
    assert resume_at - seconds == pytest.approx(PAUSE_AFTER_LOSS.total_seconds(), abs=3)
    # Everything is forgotten some time after the sale.
    for key in (queue, waiting):
        assert 3600 < await redis.ttl(key) <= 2 * 3600


async def test_joining_again_before_the_start_also_brings_the_place_back(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1, starts_in_s=600)
    for i in range(20):
        await join(shop, sale_id, f"c{i}")
    before = await order(redis, sale_id)
    await redis.flushdb()
    for i in range(20):
        await join(shop, sale_id, f"c{i}")
    assert await order(redis, sale_id) == before


async def test_somebody_elses_ticket_is_refused(shop: AsyncClient, make_sale: SaleFactory) -> None:
    sale_id, other_sale = await make_sale(admit_rate=1), await make_sale(admit_rate=1)
    ticket = (await join(shop, sale_id, "c"))["ticket_id"]
    for sale, customer, sent in (
        (sale_id, "d", ticket),
        (other_sale, "c", ticket),
        (sale_id, "c", f"1.{ticket.split('.')[1]}"),
        (sale_id, "c", "nonsense"),
    ):
        answer = await shop.get(
            f"/v1/sales/{sale}/queue/{sent}", headers={"X-Customer-Id": customer}
        )
        assert_problem(answer, 404, "TICKET_NOT_FOUND")


async def test_a_used_ticket_does_not_bring_the_old_place_back(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1)
    old = (await join(shop, sale_id, "c"))["ticket_id"]
    await join(shop, sale_id, "d")
    _, waiting, admitted = queue_keys(sale_id)
    now = int(time.time() * 1000)
    await redis.zrem(waiting, "c")
    await redis.hset(admitted, "c", now + 60_000)
    while_admitted = await join(shop, sale_id, "c")
    assert while_admitted["status"] == "ADMITTED"
    await redis.hset(admitted, "c", now - 1)

    assert (await poll(shop, sale_id, "c", old))["status"] == "ADMISSION_EXPIRED"
    assert await order(redis, sale_id) == ["d"]
    new = await join(shop, sale_id, "c")
    assert new["position"] == 2 and new["ticket_id"] != old
    # The ticket from the time of the admission is no better place either.
    assert not while_admitted["ticket_id"].startswith("e.")


async def test_the_queue_has_a_limit_but_not_for_those_who_come_back(
    redis: Redis, with_queue: Settings, client_factory: ClientFactory, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1)
    async with client_factory(with_queue.model_copy(update={"queue_max_waiting": 2})) as shop:
        ticket = (await join(shop, sale_id, "a"))["ticket_id"]
        await join(shop, sale_id, "b")
        full = await shop.post(f"/v1/sales/{sale_id}/queue", headers={"X-Customer-Id": "c"})
        assert_problem(full, 503, "QUEUE_FULL")
        assert full.headers["Retry-After"] == "30"
        await redis.flushdb()
        await join(shop, sale_id, "x")
        await join(shop, sale_id, "y")
        assert (await poll(shop, sale_id, "a", ticket))["position"] == 1


async def test_sales_without_a_queue(shop: AsyncClient, make_sale: SaleFactory) -> None:
    headers = {"X-Customer-Id": "c"}
    answer = await shop.post(f"/v1/sales/{await make_sale()}/queue", headers=headers)
    assert_problem(answer, 409, "NO_WAITING_ROOM")
    answer = await shop.post(f"/v1/sales/{uuid.uuid4()}/queue", headers=headers)
    assert_problem(answer, 404, "SALE_NOT_FOUND")
    over = await make_sale(admit_rate=1, starts_in_s=-60, ends_in_s=-1)
    answer = await shop.post(f"/v1/sales/{over}/queue", headers=headers)
    assert_problem(answer, 409, "SALE_NOT_LIVE")


async def test_a_queue_ends_with_its_sale(shop: AsyncClient, make_sale: SaleFactory) -> None:
    sale_id = await make_sale(admit_rate=1, ends_in_s=1.0)
    ticket = (await join(shop, sale_id, "c"))["ticket_id"]
    await asyncio.sleep(1.1)
    assert (await poll(shop, sale_id, "c", ticket))["status"] == "ENDED"


async def test_a_server_without_waiting_rooms_says_so(
    client: AsyncClient, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1)
    answer = await client.post(f"/v1/sales/{sale_id}/queue", headers={"X-Customer-Id": "c"})
    assert_problem(answer, 503, "WAITING_ROOM_UNAVAILABLE")


async def test_without_redis_the_place_is_kept(
    with_queue: Settings, client_factory: ClientFactory, make_sale: SaleFactory, shop: AsyncClient
) -> None:
    sale_id = await make_sale(admit_rate=1)
    ticket = (await join(shop, sale_id, "c"))["ticket_id"]
    dead = with_queue.model_copy(update={"redis_url": "redis://localhost:1/0"})
    async with client_factory(dead) as broken:
        answer = await broken.get(
            f"/v1/sales/{sale_id}/queue/{ticket}", headers={"X-Customer-Id": "c"}
        )
    assert_problem(answer, 503, "QUEUE_UNAVAILABLE")
    assert answer.headers["Retry-After"] == "2"


class StatementCounter:
    def __init__(self) -> None:
        self.count = 0

    def __call__(self, *_: Any) -> None:
        self.count += 1

    def __enter__(self) -> "StatementCounter":
        event.listen(Engine, "before_cursor_execute", self)
        return self

    def __exit__(self, *_: object) -> None:
        event.remove(Engine, "before_cursor_execute", self)


async def test_polls_do_not_touch_postgres_and_write_nothing(
    shop: AsyncClient, redis: Redis, make_sale: SaleFactory
) -> None:
    sale_id = await make_sale(admit_rate=1)
    ticket = (await join(shop, sale_id, "c"))["ticket_id"]
    before = await redis.info("persistence")
    with StatementCounter() as statements:
        for _ in range(20):
            await poll(shop, sale_id, "c", ticket)
        await join(shop, sale_id, "d")
    assert statements.count == 0
    after = await redis.info("persistence")
    # Only the one join has written: a place, a time to live, and nothing else.
    assert after["rdb_changes_since_last_save"] - before["rdb_changes_since_last_save"] <= 3


async def test_tickets_and_secrets_are_not_logged(
    shop: AsyncClient, make_sale: SaleFactory, with_queue: Settings,
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    logging.getLogger().setLevel(logging.DEBUG)
    logging.getLogger("httpx").setLevel(logging.WARNING)  # the test's own client
    sale_id = await make_sale(admit_rate=1)
    ticket = (await join(shop, sale_id, "c"))["ticket_id"]
    await poll(shop, sale_id, "c", ticket)
    await shop.get(f"/v1/sales/{sale_id}/queue/{ticket}", headers={"X-Customer-Id": "d"})
    output = capsys.readouterr()
    written = caplog.text + output.out + output.err
    assert "/queue/<ticket>" in written
    assert ticket not in written
    assert with_queue.admission_secret.get_secret_value() not in written
    assert with_queue.admission_secret.get_secret_value() not in repr(with_queue)
