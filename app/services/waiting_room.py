"""The waiting room: who may reserve, in which order, how fast (ADR-0007).

It spreads the load and makes the order fair. It never decides who gets a unit: if everything here
went wrong, the inventory strategies would still not oversell.

Buyers join and poll. Polls read Redis once and never touch Postgres: what a sale's queue needs to
know about the sale is read once per process, because none of it ever changes.
"""

import random
import uuid
from collections import OrderedDict
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import structlog
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import Settings
from app.core.admission import AdmissionKeys
from app.core.errors import AppError, sale_not_found
from app.db.merchant import all_merchants
from app.db.models import Sale, SaleStatus
from app.schemas.queue import QueueStatus, QueueTicket
from app.strategies.base import UnitsLeft

logger = structlog.stdlib.get_logger(__name__)

# No answer ever asks a buyer to wait longer than this for the next poll...
LONGEST_POLL_S = 30.0
SHORTEST_POLL_S = 2.0
# ...so after this pause everybody whose place Redis has lost had the chance to bring it back. The
# margin is for a clock that is corrected meanwhile: on a WSL laptop it jumped 1.3 s every 30 s.
PAUSE_AFTER_LOSS = timedelta(seconds=LONGEST_POLL_S + 5)
# While all units are taken, somebody near the front asks this often whether one came back.
POLL_WITHOUT_STOCK_S = 5.0
# From the admission, not from the poll that fetches the token.
ADMISSION_VALID = timedelta(minutes=3)
KEEP_AFTER_END = timedelta(hours=1)
_REMEMBERED_SALES = 10_000

_LUA = Path(__file__).parent.parent / "lua"


@dataclass(frozen=True, slots=True)
class QueueRules:
    """What never changes after a sale has been created."""

    sale_id: uuid.UUID
    tenant_id: uuid.UUID
    enabled: bool
    admit_rate_per_sec: int
    starts_at: datetime
    ends_at: datetime


def queue_keys(sale_id: uuid.UUID) -> list[str]:
    """By sale and not by stock epoch: rebuilding the stock must not touch the queue."""
    return [f"fg:queue:{sale_id}", f"fg:queue:{sale_id}:waiting", f"fg:queue:{sale_id}:admitted"]


_RULES = (
    Sale.id,
    Sale.tenant_id,
    Sale.waiting_room_enabled,
    Sale.admit_rate_per_sec,
    Sale.starts_at,
    Sale.ends_at,
)


def _to_rules(row: Any) -> QueueRules:
    return QueueRules(row[0], row[1], row[2], row[3] or 1, row[4], row[5])


async def open_queues(session: AsyncSession) -> list[QueueRules]:
    """The queues of all sales that are running, for the admitter."""
    async with session.begin():
        rows = await session.execute(
            select(*_RULES).where(
                Sale.waiting_room_enabled,
                # SOLD_OUT too: units may come back.
                Sale.status.in_([SaleStatus.LIVE, SaleStatus.SOLD_OUT]),
                Sale.ends_at > func.now(),
            )
        )
        return [_to_rules(row) for row in rows]


async def buyers_waiting(redis: Redis, sale_ids: Sequence[uuid.UUID]) -> int:
    async with redis.pipeline(transaction=False) as pipe:
        for sale_id in sale_ids:
            pipe.zcard(queue_keys(sale_id)[1])
        return sum(await pipe.execute())


def _keep_until(rules: QueueRules) -> int:
    return int((rules.ends_at + KEEP_AFTER_END).timestamp())


def to_ms_of(duration: timedelta) -> int:
    return int(duration.total_seconds() * 1000)


def to_ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


class WaitingRoom:
    def __init__(self, redis: Redis, keys: AdmissionKeys | None, max_waiting: int) -> None:
        """`keys`: None if this process has no waiting rooms (WAITING_ROOMS=off)."""
        self._redis: Any = redis
        self._keys = keys
        self._max_waiting = max_waiting
        self._enter, self._poll, self._admit = (
            redis.register_script((_LUA / f"{name}.lua").read_text())
            for name in ("queue_enter", "queue_poll", "queue_admit")
        )
        self._rules: OrderedDict[uuid.UUID, QueueRules] = OrderedDict()

    @property
    def available(self) -> bool:
        return self._keys is not None

    @property
    def keys(self) -> AdmissionKeys:
        if self._keys is None:
            raise waiting_rooms_off()
        return self._keys

    async def rules(self, session: AsyncSession, sale_id: uuid.UUID) -> QueueRules:
        """From memory if this process has seen the sale before."""
        if (known := self._rules.get(sale_id)) is not None:
            self._rules.move_to_end(sale_id)
            return known
        with all_merchants(session):  # buyers name no merchant: it is the sale's
            async with session.begin():
                row = (
                    await session.execute(select(*_RULES).where(Sale.id == sale_id))
                ).one_or_none()
        if row is None:
            raise sale_not_found(sale_id)
        rules = _to_rules(row)
        self._rules[sale_id] = rules
        if len(self._rules) > _REMEMBERED_SALES:
            self._rules.popitem(last=False)
        return rules

    async def open(self, sale_id: uuid.UUID, ends_at: datetime, *, empty_it: bool = False) -> None:
        """For a new sale: an empty queue. A queue that is not there counts as lost, and after a
        loss nobody is admitted for a while. If this fails, exactly that happens, and no more."""
        queue, waiting, admitted = queue_keys(sale_id)
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                if empty_it:
                    pipe.delete(queue, waiting, admitted)
                pipe.hsetnx(queue, "resume_at", 0)
                pipe.expireat(queue, ends_at + KEEP_AFTER_END)
                await pipe.execute()
        except (RedisError, OSError) as exc:
            logger.warning("queue_not_opened", sale_id=str(sale_id), error=repr(exc))

    async def admit(self, rules: QueueRules, units: UnitsLeft | None) -> int:
        """One round: how many of the waiting buyers were let in. `units`: None if unknown."""
        return int(
            await self._admit(
                keys=queue_keys(rules.sale_id),
                args=[
                    rules.admit_rate_per_sec,
                    units.available if units else -1,
                    units.held if units else 0,
                    to_ms_of(ADMISSION_VALID),
                    to_ms(rules.starts_at),
                    to_ms(rules.ends_at),
                    _keep_until(rules),
                    to_ms_of(PAUSE_AFTER_LOSS),
                ],
            )
        )

    async def join(
        self, session: AsyncSession, sale_id: uuid.UUID, customer_id: str
    ) -> QueueTicket:
        """Safe to repeat: a customer has one place per sale."""
        rules = await self._queue_of(session, sale_id)
        outcome, *value = await self._enter_queue(rules, customer_id, "")
        match outcome:
            case "ENDED":
                raise _not_joinable("SALE_NOT_LIVE", "Sale is over")
            case "SOLD_OUT":
                raise _not_joinable("SOLD_OUT", "Sold out")
            case "FULL":
                raise AppError(
                    code="QUEUE_FULL",
                    status=503,
                    title="The queue is full",
                    extensions={"retryable": True},
                    headers={"Retry-After": "30"},
                )
            case _:
                # An admitted buyer gets the present time: they have used the place they had.
                place = float(value[0])
                ticket = self.keys.ticket(sale_id, customer_id, int(place) if place >= 1 else None)
        return await self._look(rules, customer_id, ticket)

    async def poll(
        self, session: AsyncSession, sale_id: uuid.UUID, customer_id: str, ticket: str
    ) -> QueueTicket:
        place = self.keys.place_on_ticket(ticket, sale_id, customer_id)
        if place is None:
            raise AppError(
                code="TICKET_NOT_FOUND",
                status=404,
                title="Ticket not found",
                detail="This ticket is not yours, or not for this sale.",
            )
        rules = await self._queue_of(session, sale_id)
        return await self._look(rules, customer_id, ticket, place)

    async def admitted_until(
        self, session: AsyncSession, sale_id: uuid.UUID, customer_id: str, token: str | None
    ) -> datetime | None:
        """Until when this buyer may reserve, or None if the sale has no waiting room. The time may
        be over: only Postgres's clock can tell, and an earlier answer is replayed all the same.

        A missing or forged token ends here, without Postgres."""
        rules = await self.rules(session, sale_id)
        if not rules.enabled:
            return None
        until = self.keys.valid_until(token, sale_id, customer_id)
        if until is None:
            structlog.contextvars.bind_contextvars(
                sale_id=str(sale_id), tenant_id=str(rules.tenant_id)
            )
            raise admission_required("Join the queue, and reserve when you are admitted.")
        return until

    async def _look(
        self, rules: QueueRules, customer_id: str, ticket: str, place: float | None = None
    ) -> QueueTicket:
        def answer(status: QueueStatus, detail: str | None = None, **more: Any) -> QueueTicket:
            return QueueTicket(ticket_id=ticket, status=status, detail=detail, **more)

        async def read() -> list[Any]:
            async with _redis_errors():
                return list(await self._poll(keys=queue_keys(rules.sale_id), args=[customer_id]))

        now, state, resume_at, ahead, admitted_until = await read()
        if admitted_until > now:
            until = datetime.fromtimestamp(admitted_until / 1000, UTC)
            return answer(
                QueueStatus.ADMITTED,
                admission_token=self.keys.token(rules.sale_id, customer_id, until),
                admission_expires_at=until,
            )
        if now >= to_ms(rules.ends_at):
            return answer(QueueStatus.ENDED)
        if state == "SOLD_OUT":
            return answer(QueueStatus.SOLD_OUT)
        if ahead < 0 and admitted_until:
            return answer(QueueStatus.ADMISSION_EXPIRED, "Join again to get a new place.")
        if ahead < 0:
            # Redis has lost this buyer. The ticket proves the place.
            assert place is not None, "joining gives a place"
            await self._enter_queue(rules, customer_id, _score(place))
            now, state, resume_at, ahead, admitted_until = await read()
            logger.info("place_brought_back", sale_id=str(rules.sale_id))
            if ahead < 0:  # admitted, sold out or over in this very moment
                return answer(QueueStatus.WAITING, poll_after_ms=int(SHORTEST_POLL_S * 1000))

        until_start_s = (to_ms(rules.starts_at) - now) / 1000
        pause_s = (resume_at - now) / 1000
        has_stock = state != "PAUSED"
        return answer(
            QueueStatus.WAITING,
            None if has_stock else "No units are available at the moment. Some may come back.",
            position=ahead + 1 if until_start_s <= 0 else None,
            poll_after_ms=int(
                1000
                * poll_after_s(
                    ahead / rules.admit_rate_per_sec, until_start_s, pause_s, has_stock=has_stock
                )
            ),
        )

    async def _queue_of(self, session: AsyncSession, sale_id: uuid.UUID) -> QueueRules:
        rules = await self.rules(session, sale_id)
        structlog.contextvars.bind_contextvars(sale_id=str(sale_id), tenant_id=str(rules.tenant_id))
        if not rules.enabled:
            raise AppError(
                code="NO_WAITING_ROOM",
                status=409,
                title="This sale has no waiting room",
                detail="Reserve directly.",
            )
        _ = self.keys  # refuses if waiting rooms are off
        return rules

    async def _enter_queue(self, rules: QueueRules, customer_id: str, place: str) -> list[Any]:
        async with _redis_errors():
            return list(
                await self._enter(
                    keys=queue_keys(rules.sale_id),
                    args=[
                        customer_id,
                        _score(self.keys.early_place(rules.sale_id, customer_id)),
                        to_ms(rules.starts_at),
                        to_ms(rules.ends_at),
                        _keep_until(rules),
                        self._max_waiting,
                        to_ms_of(PAUSE_AFTER_LOSS),
                        place,
                    ],
                )
            )


def poll_after_s(
    expected_wait_s: float, until_start_s: float, pause_s: float, *, has_stock: bool
) -> float:
    """When to ask again. Nobody is admitted faster than the sale's rate, so the turn cannot come
    before `expected_wait_s`: asking then is early enough, and spreads the polls by itself.

    Far from the start the answer does not depend on the place, so that it cannot be guessed."""
    until_open = max(0.0, until_start_s, pause_s)
    if until_open > LONGEST_POLL_S:
        return LONGEST_POLL_S * random.uniform(0.8, 1)
    shortest = SHORTEST_POLL_S if has_stock else POLL_WITHOUT_STOCK_S
    wait = until_open + expected_wait_s + random.uniform(0, 1)
    if wait > LONGEST_POLL_S:
        return LONGEST_POLL_S * random.uniform(0.8, 1)
    return max(shortest, wait)


def create_waiting_room(settings: Settings, redis: Redis) -> WaitingRoom:
    """Refuses to start without a usable secret, if one is needed."""
    keys = None
    if settings.waiting_rooms:
        secret = settings.admission_secret.get_secret_value()
        if not secret.strip():
            raise ValueError("WAITING_ROOMS=on needs ADMISSION_SECRET")
        keys = AdmissionKeys(secret)
    return WaitingRoom(redis, keys, settings.queue_max_waiting)


def admission_required(detail: str) -> AppError:
    # Not a Rejection: with a valid token the same request may succeed.
    return AppError(
        code="ADMISSION_REQUIRED", status=403, title="Admission required", detail=detail
    )


def waiting_rooms_off() -> AppError:
    return AppError(
        code="WAITING_ROOM_UNAVAILABLE",
        status=503,
        title="Waiting room not available",
        detail="This sale needs a waiting room, but this server runs without them.",
    )


def _score(place: float) -> str:
    return repr(place) if place < 1 else str(int(place))


def _not_joinable(code: str, title: str) -> AppError:
    return AppError(code=code, status=409, title=title, detail="Nobody can join this queue now.")


@asynccontextmanager
async def _redis_errors() -> AsyncIterator[None]:
    """The place is safe in the ticket, so "try again" is the whole answer."""
    try:
        yield
    except (RedisError, OSError) as exc:
        logger.error("queue_not_available", error=repr(exc))
        raise AppError(
            code="QUEUE_UNAVAILABLE",
            status=503,
            title="The queue is not available",
            detail="Your place is kept. Ask again with the same ticket.",
            extensions={"retryable": True},
            headers={"Retry-After": "2"},
        ) from exc
