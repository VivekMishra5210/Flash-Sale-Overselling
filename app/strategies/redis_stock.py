"""The stock of a sale in Redis: key names, and typed calls of the Lua scripts in `app/lua/`.

Knows nothing about Postgres; `redis_lua.py` connects the two. Every change to a hold is one script,
and every script is safe to repeat, so a timeout never has to be interpreted.

The keys of a sale carry its epoch, not its id: after a reset it has a new epoch and so new keys,
and a hold from before still points to the old ones.
"""

import uuid
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import ResponseError

EVENTS = "fg:events"  # the stream; workers/stream_persister.py reads it
GROUP = "postgres"
_EPOCHS = "fg:epochs"  # hash: epoch -> sale id, for expiry
BATCH = 500  # commands per round trip

_LUA = Path(__file__).parent.parent / "lua"


class HoldStatus(StrEnum):
    HELD = "HELD"
    SOLD = "SOLD"
    RELEASED = "RELEASED"
    EXPIRED = "EXPIRED"


class ReserveOutcome(StrEnum):
    NEW = "NEW"
    KNOWN = "KNOWN"  # an earlier call with the same reservation id already did it
    MISSING = "MISSING"  # Redis does not have this sale
    ENDED = "ENDED"
    SOLD_OUT = "SOLD_OUT"
    CUSTOMER_LIMIT = "CUSTOMER_LIMIT"


@dataclass(frozen=True, slots=True)
class ReserveAnswer:
    outcome: ReserveOutcome
    status: HoldStatus | None = None
    expires_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class SaleStock:
    sale_id: uuid.UUID
    tenant_id: uuid.UUID
    units: int
    customer_limit: int
    hold_ttl_seconds: int
    ends_at: datetime


@dataclass(frozen=True, slots=True)
class Hold:
    id: uuid.UUID
    epoch: uuid.UUID
    sale_id: uuid.UUID
    tenant_id: uuid.UUID
    customer_id: str
    quantity: int
    expires_at: datetime
    status: HoldStatus

    @classmethod
    def parse(cls, reservation_id: str | uuid.UUID, fields: dict[str, str], status: str) -> "Hold":
        """From a reservation hash or a stream event, which use the same field names."""
        return cls(
            id=uuid.UUID(str(reservation_id)),
            epoch=uuid.UUID(fields["epoch"]),
            sale_id=uuid.UUID(fields["sale_id"]),
            tenant_id=uuid.UUID(fields["tenant_id"]),
            customer_id=fields["customer_id"],
            quantity=int(fields["quantity"]),
            expires_at=_from_ms(fields["expires_at_ms"]),
            status=HoldStatus(status),
        )


@dataclass(frozen=True, slots=True)
class Counters:
    available: int
    held: int
    sold: int


@dataclass(frozen=True, slots=True)
class Snapshot:
    counters: Counters | None  # None if Redis does not have the sale
    last_entry_id: str  # of the stream, at the same moment


def entry_order(entry_id: str) -> tuple[int, int]:
    """Stream ids are `<milliseconds>-<number>`; as text they would sort wrongly."""
    milliseconds, _, number = entry_id.partition("-")
    return int(milliseconds), int(number or 0)


def _to_ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


def _from_ms(milliseconds: str) -> datetime:
    return datetime.fromtimestamp(int(milliseconds) / 1000, UTC)


def _sale_key(epoch: uuid.UUID) -> str:
    return f"fg:{epoch}:sale"


def _holds_key(epoch: uuid.UUID) -> str:
    return f"fg:{epoch}:holds"


def _customer_key(epoch: uuid.UUID, customer_id: str) -> str:
    return f"fg:{epoch}:customer:{customer_id}"


def _reservation_key(reservation_id: uuid.UUID) -> str:
    return f"fg:reservation:{reservation_id}"


def _keys(epoch: uuid.UUID, reservation_id: uuid.UUID, customer_id: str) -> list[str]:
    """In the order that reserve.lua and end_hold.lua expect."""
    return [
        _reservation_key(reservation_id),
        _sale_key(epoch),
        _holds_key(epoch),
        f"fg:{epoch}:customers",
        _customer_key(epoch, customer_id),
        EVENTS,
    ]


class RedisStock:
    def __init__(self, redis: Redis, keep_after_end_s: int) -> None:
        """`keep_after_end_s`: how long a sale's keys, finished reservations included, outlive the
        sale. Longer than idempotency keys, so a late retry still finds its reservation."""
        # redis-py types every reply as bytes or str; ours are str (decode_responses).
        self._redis: Any = redis
        self._keep_after_end_s = keep_after_end_s
        self._create, self._reserve, self._end_hold, self._snapshot, self._restore = (
            redis.register_script((_LUA / f"{name}.lua").read_text())
            for name in ("create", "reserve", "end_hold", "snapshot", "restore")
        )

    async def create(
        self, epoch: uuid.UUID, sale: SaleStock, counters: Counters | None = None
    ) -> bool:
        """With full stock unless `counters` says otherwise."""
        counters = counters or Counters(sale.units, 0, 0)
        created = await self._create(
            keys=[_sale_key(epoch), _EPOCHS],
            args=[
                str(epoch),
                str(sale.sale_id),
                str(sale.tenant_id),
                counters.available,
                sale.customer_limit,
                sale.hold_ttl_seconds * 1000,
                _to_ms(sale.ends_at),
                self._keep_until(sale),
                counters.held,
                counters.sold,
            ],
        )
        return bool(created)

    def _keep_until(self, sale: SaleStock) -> int:
        return int(sale.ends_at.timestamp()) + self._keep_after_end_s

    async def restore(
        self, epoch: uuid.UUID, sale: SaleStock, holds: Sequence[Hold], counters: Counters
    ) -> bool:
        """A rebuilt stock. The sale itself comes last, so nobody can use a half-written one. False
        if a later rebuild has overtaken this one."""
        keep_until = self._keep_until(sale)
        units: Counter[str] = Counter()
        for start in range(0, len(holds), BATCH):
            async with self._redis.pipeline(transaction=False) as pipe:
                for hold in holds[start : start + BATCH]:
                    if hold.status in (HoldStatus.HELD, HoldStatus.SOLD):
                        units[hold.customer_id] += hold.quantity
                    await self._restore(
                        keys=[
                            _reservation_key(hold.id),
                            _holds_key(epoch),
                            _customer_key(epoch, hold.customer_id),
                        ],
                        args=[
                            str(epoch),
                            str(hold.id),
                            str(sale.sale_id),
                            str(sale.tenant_id),
                            hold.customer_id,
                            hold.quantity,
                            _to_ms(hold.expires_at),
                            hold.status.value,
                            keep_until,
                        ],
                        client=pipe,
                    )
                if not all(await pipe.execute()):
                    return False
        if units:
            async with self._redis.pipeline(transaction=True) as pipe:
                pipe.hset(f"fg:{epoch}:customers", mapping=dict(units))
                pipe.expireat(f"fg:{epoch}:customers", keep_until)
                await pipe.execute()
        return await self.create(epoch, sale, counters)

    async def delete(self, epoch: uuid.UUID) -> None:
        """The counters and the list of holds. What is left times out."""
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.delete(_sale_key(epoch), _holds_key(epoch), f"fg:{epoch}:customers")
            pipe.hdel(_EPOCHS, str(epoch))
            await pipe.execute()

    async def epochs_of(self, sale_id: uuid.UUID) -> list[uuid.UUID]:
        stocks = await self._redis.hgetall(_EPOCHS)
        return [uuid.UUID(epoch) for epoch, sale in stocks.items() if sale == str(sale_id)]

    async def exists(self, epoch: uuid.UUID) -> bool:
        return bool(await self._redis.exists(_sale_key(epoch)))

    async def sold_out(self, epoch: uuid.UUID) -> bool | None:
        """None if Redis does not have the sale."""
        flag = await self._redis.hget(_sale_key(epoch), "sold_out")
        return None if flag is None else flag == "1"

    async def reserve(
        self,
        epoch: uuid.UUID,
        reservation_id: uuid.UUID,
        customer_id: str,
        quantity: int,
        *,
        sell: bool = False,
    ) -> ReserveAnswer:
        answer = await self._reserve(
            keys=_keys(epoch, reservation_id, customer_id),
            args=[str(epoch), str(reservation_id), customer_id, quantity, int(sell)],
        )
        outcome = ReserveOutcome(answer[0])
        if len(answer) == 1:
            return ReserveAnswer(outcome)
        return ReserveAnswer(outcome, HoldStatus(answer[1]), _from_ms(answer[2]))

    async def end_hold(
        self, epoch: uuid.UUID, reservation_id: uuid.UUID, status: HoldStatus
    ) -> tuple[bool, HoldStatus | None]:
        """(did this call end it, its status now). The status is None if this epoch does not know
        the reservation or its sale: nobody can say how it ended."""
        # A reservation's customer never changes, so reading it first is safe.
        customer_id = await self._redis.hget(_reservation_key(reservation_id), "customer_id")
        if customer_id is None:
            return False, None
        answer = await self._end_hold(
            keys=_keys(epoch, reservation_id, customer_id),
            args=[str(reservation_id), status.value, str(epoch)],
        )
        return bool(answer[0]), HoldStatus(answer[1]) if len(answer) > 1 else None

    async def find(self, reservation_id: uuid.UUID) -> Hold | None:
        fields = await self._redis.hgetall(_reservation_key(reservation_id))
        return Hold.parse(reservation_id, fields, fields["status"]) if fields else None

    async def statuses(self, reservation_ids: Sequence[uuid.UUID]) -> list[HoldStatus | None]:
        async with self._redis.pipeline(transaction=False) as pipe:
            for reservation_id in reservation_ids:
                pipe.hget(_reservation_key(reservation_id), "status")
            return [HoldStatus(status) if status else None for status in await pipe.execute()]

    async def due_holds(self, epoch: uuid.UUID, limit: int) -> list[uuid.UUID]:
        due = await self._redis.zrange(
            _holds_key(epoch), "-inf", await self._now_ms(), byscore=True, offset=0, num=limit
        )
        return [uuid.UUID(reservation_id) for reservation_id in due]

    async def oldest_overdue_s(self, epochs: Sequence[uuid.UUID]) -> float:
        """How long the oldest hold past its deadline has waited to be returned; 0 if none."""
        now = await self._now_ms()
        async with self._redis.pipeline(transaction=False) as pipe:
            for epoch in epochs:
                pipe.zrange(_holds_key(epoch), 0, 0, withscores=True)
            first = [deadline for holds in await pipe.execute() for _, deadline in holds]
        return max(0.0, (now - min(first)) / 1000) if first else 0.0

    async def customer_due_holds(self, epoch: uuid.UUID, customer_id: str) -> list[uuid.UUID]:
        due = await self._redis.zrange(
            _customer_key(epoch, customer_id), "-inf", await self._now_ms(), byscore=True
        )
        return [uuid.UUID(reservation_id) for reservation_id in due]

    async def sales_with_due_holds(self) -> list[uuid.UUID]:
        epochs = await self._redis.hgetall(_EPOCHS)
        now = await self._now_ms()
        async with self._redis.pipeline(transaction=False) as pipe:
            for epoch in epochs:
                pipe.exists(_sale_key(uuid.UUID(epoch)))
                pipe.zcount(_holds_key(uuid.UUID(epoch)), "-inf", now)
            answers = await pipe.execute()
        due = []
        gone = []
        for (epoch, sale_id), exists, overdue in zip(
            epochs.items(), answers[::2], answers[1::2], strict=True
        ):
            if not exists:
                gone.append(epoch)  # over long ago; an epoch is never used again
            elif overdue:
                due.append(uuid.UUID(sale_id))
        if gone:
            await self._redis.hdel(_EPOCHS, *gone)
        return due

    async def counters(self, epoch: uuid.UUID) -> Counters | None:
        values = await self._redis.hmget(_sale_key(epoch), ["available", "held", "sold"])
        if None in values:
            return None
        available, held, sold = (int(value) for value in values if value is not None)
        return Counters(available, held, sold)

    async def snapshot(self, epoch: uuid.UUID) -> Snapshot:
        last_entry_id, *counters = await self._snapshot(keys=[_sale_key(epoch), EVENTS])
        return Snapshot(Counters(*map(int, counters)) if counters else None, last_entry_id)

    async def statuses_in(
        self, epoch: uuid.UUID, reservation_ids: Sequence[uuid.UUID]
    ) -> list[HoldStatus | None]:
        """Like `statuses`, but None also for what only an earlier epoch knows."""
        found: list[HoldStatus | None] = []
        for start in range(0, len(reservation_ids), BATCH):
            async with self._redis.pipeline(transaction=False) as pipe:
                for reservation_id in reservation_ids[start : start + BATCH]:
                    pipe.hmget(_reservation_key(reservation_id), ["status", "epoch"])
                answers = await pipe.execute()
            found += [
                HoldStatus(status) if status and its_epoch == str(epoch) else None
                for status, its_epoch in answers
            ]
        return found

    async def run_id(self) -> str:
        """Changes when Redis restarts."""
        return str((await self._redis.info("server"))["run_id"])

    async def now(self) -> datetime:
        return _from_ms(str(await self._now_ms()))

    async def _now_ms(self) -> int:
        seconds, microseconds = await self._redis.time()
        return int(seconds) * 1000 + int(microseconds) // 1000


class EventStream:
    """The stream as its single reader sees it. All readers share one consumer name, so whoever
    reads next gets what a dead one left unacknowledged."""

    def __init__(self, redis: Redis) -> None:
        self._redis: Any = redis
        self._trim = redis.register_script((_LUA / "trim.lua").read_text())

    async def create_group(self) -> None:
        """From the first entry: what was written before the group existed counts too."""
        try:
            await self._redis.xgroup_create(EVENTS, GROUP, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):  # it exists already
                raise

    async def read(self, limit: int) -> list[tuple[str, dict[str, str]]]:
        """The oldest entries that are not acknowledged; only if there are none, new ones."""
        for start in ("0", ">"):
            try:
                streams = await self._redis.xreadgroup(
                    GROUP, "persister", {EVENTS: start}, count=limit
                )
            except ResponseError as exc:
                if "NOGROUP" not in str(exc):
                    raise
                await self.create_group()  # the first read on this Redis
                return await self.read(limit)
            entries = [entry for _, found in streams or [] for entry in found]
            if entries:
                return entries
        return []

    async def acknowledge(self, entry_ids: Sequence[str]) -> None:
        await self._redis.xack(EVENTS, GROUP, *entry_ids)
        await self._trim(keys=[EVENTS], args=[GROUP])

    async def events_between(
        self, epoch: uuid.UUID, after: str, until: str
    ) -> AsyncIterator[dict[str, str]]:
        """The events of one epoch after `after`, up to and including `until`, oldest first."""
        while entry_order(after) < entry_order(until):
            entries = await self._redis.xrange(EVENTS, f"({after}", until, count=BATCH)
            for _, fields in entries:
                if fields["epoch"] == str(epoch):
                    yield fields
            if len(entries) < BATCH:
                return
            after = entries[-1][0]

    async def backlog(self) -> tuple[int, timedelta]:
        """The stream's length, and how long its oldest entry that Postgres may lack has waited."""
        length = int(await self._redis.xlen(EVENTS))
        if not length:
            return 0, timedelta(0)
        after = "-"
        for group in await self._redis.xinfo_groups(EVENTS):
            if group["name"] == GROUP:
                oldest = (await self._redis.xpending(EVENTS, GROUP))["min"]
                after = oldest or f"({group['last-delivered-id']}"
        entries = await self._redis.xrange(EVENTS, after, "+", count=1)
        if not entries:
            return length, timedelta(0)
        seconds, microseconds = await self._redis.time()
        now = timedelta(seconds=int(seconds), microseconds=int(microseconds))
        return length, now - timedelta(milliseconds=entry_order(entries[0][0])[0])

    async def waiting(self) -> int:
        """Entries that Postgres may not have yet. 0 = drained."""
        if not await self._redis.exists(EVENTS):
            return 0
        for group in await self._redis.xinfo_groups(EVENTS):
            if group["name"] == GROUP:
                # Redis cannot always tell the lag; then every entry counts.
                unread = await self._redis.xlen(EVENTS) if group["lag"] is None else group["lag"]
                return int(group["pending"]) + int(unread)
        return int(await self._redis.xlen(EVENTS))
