"""Creating and releasing holds. The transactions live here, not in the strategy (ADR-0001)."""

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, assert_never

import structlog
from sqlalchemy import DateTime, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError, Rejection, sale_not_found
from app.db.merchant import all_merchants, one_merchant
from app.db.models import Reservation, ReservationStatus, Sale, SaleStatus
from app.observability.metrics import LEASE_SECONDS, RESERVATIONS, count_reserve, timed
from app.schemas.reservations import ReservationResponse
from app.services import idempotency
from app.services.waiting_room import WaitingRoom, admission_required
from app.strategies.base import (
    Conflict,
    CustomerLimitReached,
    InventoryStrategy,
    ReserveCommand,
    Reserved,
    ReserveResult,
    SaleClosed,
    SoldOut,
    StockUnavailable,
)

logger = structlog.stdlib.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class CreatedReservation:
    reservation: ReservationResponse
    replayed: bool  # an earlier request with the same key created it


async def create_reservation(
    session: AsyncSession,
    strategy: InventoryStrategy,
    *,
    sale_id: uuid.UUID,
    customer_id: str,
    quantity: int,
    idempotency_key: str,
    waiting_room: WaitingRoom | None = None,
    admission_token: str | None = None,
) -> CreatedReservation:
    with count_reserve():
        created = await _create(
            session,
            strategy,
            sale_id=sale_id,
            customer_id=customer_id,
            quantity=quantity,
            idempotency_key=idempotency_key,
            waiting_room=waiting_room,
            admission_token=admission_token,
        )
    RESERVATIONS.labels("REPLAYED" if created.replayed else "HELD").inc()
    return created


async def _create(
    session: AsyncSession,
    strategy: InventoryStrategy,
    *,
    sale_id: uuid.UUID,
    customer_id: str,
    quantity: int,
    idempotency_key: str,
    waiting_room: WaitingRoom | None,
    admission_token: str | None,
) -> CreatedReservation:
    admitted_until = None
    if waiting_room is not None:
        # Before anything else: without a token of ours there is nothing to look up.
        admitted_until = await waiting_room.admitted_until(
            session, sale_id, customer_id, admission_token
        )
    if strategy.in_redis:
        return await _create_in_redis(
            session,
            strategy,
            sale_id=sale_id,
            customer_id=customer_id,
            quantity=quantity,
            idempotency_key=idempotency_key,
            admitted_until=admitted_until,
        )
    # Transaction: idempotency key + sale check + counter change + reservation row + stored answer.
    # Any error raised inside the block rolls everything back; leaving it normally commits. The
    # strategy's guard is entered first and left last, so `local_lock` still holds its lock while
    # the commit runs.
    async with strategy.guard(sale_id), session.begin():
        sale, in_window, expires_at, not_admitted = await _read_sale(
            session, sale_id, admitted_until
        )

        # The key comes before every check on the sale: a buyer whose first answer got lost must
        # still receive it after the sale has sold out or ended.
        with one_merchant(session, sale.tenant_id):
            outcome = await idempotency.run_in_transaction(
                session,
                _request(sale, customer_id, quantity, idempotency_key),
                201,
                lambda: _reserve(
                    session, strategy, sale, in_window, expires_at, customer_id, quantity
                ),
                known_rejection=(
                    _sold_out() if sale.status == SaleStatus.SOLD_OUT and in_window else None
                ),
                refuse_new=not_admitted,
            )
    return _created(outcome)


async def _create_in_redis(
    session: AsyncSession,
    strategy: InventoryStrategy,
    *,
    sale_id: uuid.UUID,
    customer_id: str,
    quantity: int,
    idempotency_key: str,
    admitted_until: datetime | None,
) -> CreatedReservation:
    """The stock is not in Postgres, so no transaction can cover both it and the key. Hence a lease
    (ADR-0003), and a reservation id that is saved before Redis hears of it (ADR-0002): whoever
    continues after a crash uses the same id, and Redis then finds the reservation it has made."""
    async with session.begin():
        sale, in_window, expires_at, not_admitted = await _read_sale(
            session, sale_id, admitted_until
        )
    with one_merchant(session, sale.tenant_id):
        return await _reserve_in_redis(
            session,
            strategy,
            sale,
            in_window,
            expires_at,
            customer_id,
            quantity,
            idempotency_key,
            not_admitted,
        )


async def _reserve_in_redis(
    session: AsyncSession,
    strategy: InventoryStrategy,
    sale: Sale,
    in_window: bool,
    expires_at: datetime,
    customer_id: str,
    quantity: int,
    idempotency_key: str,
    not_admitted: AppError | None,
) -> CreatedReservation:
    request = _request(sale, customer_id, quantity, idempotency_key)

    # `sales.status` may lag behind Redis, so SOLD_OUT here only means that the sale is running.
    # No key is saved for a sale that is not: a saved one tells `warm` that units may be gone.
    if sale.status not in (SaleStatus.LIVE, SaleStatus.SOLD_OUT) or not in_window:
        return _created(await _stored_or_raise(session, request, _sale_not_live()))
    try:
        if sale.stock_epoch is None:
            logger.error("sale_not_in_redis")
            raise StockUnavailable
        if sale.stock_paused_at is not None:
            raise StockUnavailable
        sold_out = await strategy.is_sold_out(sale.stock_epoch)
    except StockUnavailable as unavailable:
        return _created(await _stored_or_raise(session, request, unavailable))

    # Transaction 1: the lease. For most buyers the answer is already certain and is stored here.
    with timed(LEASE_SECONDS.labels("acquire")):
        lease = await idempotency.acquire_lease(
            session,
            request,
            reservation_id=uuid.uuid4(),
            known_rejection=_sold_out() if sold_out else None,
            refuse_new=not_admitted,
        )
    if isinstance(lease, idempotency.Outcome):
        return _created(lease)
    assert lease.reservation_id is not None
    command = ReserveCommand(
        sale_id=sale.id,
        tenant_id=sale.tenant_id,
        customer_id=customer_id,
        quantity=quantity,
        reservation_id=lease.reservation_id,
        expires_at=expires_at,  # not used: Redis sets the deadline by its own clock
        per_customer_limit=sale.per_customer_limit,
        stock_epoch=sale.stock_epoch,
    )
    try:
        # A lease in spite of `not_admitted` was taken over. The first request was admitted, but it
        # may have died before it reached Redis. Then there is nothing to finish, and an admission
        # that is over cannot begin something new.
        if not_admitted and not await strategy.knows_reservation(
            sale.stock_epoch, lease.reservation_id
        ):
            raise not_admitted
        # No transaction, and so no database connection, is held during this call.
        result = await strategy.reserve(session, command)

        async def answer() -> ReservationResponse:
            # The unit came from this epoch's stock. If the stock was rebuilt since, the rebuild did
            # not count us, and the unit may belong to somebody else.
            await strategy.require_open(session, sale.id, sale.stock_epoch)
            return _answer(command, result)

        # Transaction 2: the stored answer, if the lease is still ours.
        with timed(LEASE_SECONDS.labels("complete")):
            async with session.begin():
                outcome = await idempotency.complete_lease(session, lease, 201, answer)
    except Exception:
        await idempotency.expire_lease(session, lease)
        raise
    return _created(outcome)


async def _stored_or_raise(
    session: AsyncSession, request: idempotency.IdempotentRequest, otherwise: AppError
) -> idempotency.Outcome:
    """A buyer whose first answer got lost must receive it even when nothing can be sold."""
    outcome = await idempotency.find_outcome(session, request)
    if outcome is None:
        raise otherwise
    return outcome


def _created(outcome: idempotency.Outcome) -> CreatedReservation:
    outcome.raise_if_rejected()
    return CreatedReservation(
        ReservationResponse.model_validate(outcome.body), replayed=outcome.replayed
    )


def _request(
    sale: Sale, customer_id: str, quantity: int, idempotency_key: str
) -> idempotency.IdempotentRequest:
    return idempotency.IdempotentRequest(
        tenant_id=sale.tenant_id,
        customer_id=customer_id,
        key=idempotency_key,
        sale_id=sale.id,
        request_hash=idempotency.hash_request(
            "POST", f"/v1/sales/{sale.id}/reservations", {"quantity": quantity}
        ),
    )


async def _read_sale(
    session: AsyncSession, sale_id: uuid.UUID, admitted_until: datetime | None
) -> tuple[Sale, bool, datetime, AppError | None]:
    """The sale, whether now is between its start and end, when a hold made now would end, and why
    this buyer may not begin a new reservation, if so. Times come from the database clock. A hold
    never outlives its sale."""
    ttl = func.make_interval(0, 0, 0, 0, 0, 0, Sale.hold_ttl_seconds)
    with all_merchants(session):  # buyers name no merchant: it is the sale's
        row = (
            await session.execute(
                select(
                    Sale,
                    (Sale.starts_at <= func.now()) & (Sale.ends_at > func.now()),
                    func.least(func.now() + ttl, Sale.ends_at, type_=DateTime(timezone=True)),
                    func.now(),
                ).where(Sale.id == sale_id)
            )
        ).one_or_none()
    if row is None:  # without a sale there is no tenant to store a key for
        raise sale_not_found(sale_id)
    sale, in_window, expires_at, now = row
    structlog.contextvars.bind_contextvars(sale_id=str(sale.id), tenant_id=str(sale.tenant_id))
    not_admitted = None
    if sale.waiting_room_enabled:
        if admitted_until is None:  # a caller that forgot to check the token
            raise admission_required("This sale has a waiting room.")
        if admitted_until <= now:
            not_admitted = admission_required("Your admission is over; join the queue again.")
    return sale, in_window, expires_at, not_admitted


async def _reserve(
    session: AsyncSession,
    strategy: InventoryStrategy,
    sale: Sale,
    in_window: bool,
    expires_at: datetime,
    customer_id: str,
    quantity: int,
) -> ReservationResponse:
    if sale.status != SaleStatus.LIVE or not in_window:
        raise _sale_not_live()
    if sale.stock_epoch is not None:
        # Redis owns this stock, but this process runs a Postgres strategy. The counters in Postgres
        # may be behind, so selling from them could oversell.
        logger.error("wrong_strategy_for_sale", strategy=strategy.name)
        raise StockUnavailable

    command = ReserveCommand(
        sale_id=sale.id,
        tenant_id=sale.tenant_id,
        customer_id=customer_id,
        quantity=quantity,
        reservation_id=uuid.uuid4(),
        expires_at=expires_at,
        per_customer_limit=sale.per_customer_limit,
    )
    return _answer(command, await strategy.reserve(session, command))


def _answer(command: ReserveCommand, result: ReserveResult) -> ReservationResponse:
    match result:
        case Reserved():
            return ReservationResponse(
                id=command.reservation_id,
                sale_id=command.sale_id,
                customer_id=command.customer_id,
                quantity=command.quantity,
                status=ReservationStatus.HELD,
                expires_at=result.expires_at or command.expires_at,
            )
        case SoldOut():
            raise _sold_out()
        case CustomerLimitReached():
            raise Rejection(
                code="CUSTOMER_LIMIT_REACHED",
                status=409,
                title="Customer limit reached",
                detail=f"At most {command.per_customer_limit} unit(s) per customer in this sale.",
            )
        case Conflict():
            raise AppError(
                code="RESERVATION_CONFLICT",
                status=409,
                title="Too much contention",
                detail="The reservation lost to concurrent requests; try again.",
                extensions={"retryable": True},
            )
        case SaleClosed():
            raise _sale_not_live()
        case _:
            assert_never(result)


async def release_reservation(
    session: AsyncSession,
    strategy: InventoryStrategy,
    *,
    reservation_id: uuid.UUID,
    customer_id: str,
) -> None:
    """Safe to repeat: a hold that is already released or expired needs nothing more."""
    with all_merchants(session):  # whose reservation is it?
        hold = await _owner(session, strategy, reservation_id)
    if hold is None or hold.customer_id != customer_id:  # do not reveal that it exists
        raise reservation_not_found(reservation_id)
    structlog.contextvars.bind_contextvars(sale_id=str(hold.sale_id), tenant_id=str(hold.tenant_id))
    with one_merchant(session, hold.tenant_id):
        await _release(session, strategy, reservation_id, hold.sale_id)


async def _owner(
    session: AsyncSession, strategy: InventoryStrategy, reservation_id: uuid.UUID
) -> Any:
    async with session.begin():
        await strategy.persist_hold(session, reservation_id)
        # Read first, because the guard needs the sale. A hold's sale and customer never change.
        return (
            await session.execute(
                select(Reservation.sale_id, Reservation.tenant_id, Reservation.customer_id).where(
                    Reservation.id == reservation_id
                )
            )
        ).one_or_none()


async def _release(
    session: AsyncSession,
    strategy: InventoryStrategy,
    reservation_id: uuid.UUID,
    sale_id: uuid.UUID,
) -> None:
    # Transaction: hold status + counters + ledger + sale status.
    async with strategy.guard(sale_id), session.begin():
        if await strategy.release(session, reservation_id):
            # With redis_lua: before we say "released", Postgres must know it too. Otherwise a
            # rebuild after a loss of data would bring the hold back.
            await strategy.persist_hold(session, reservation_id)
            return
        status = await session.scalar(
            select(Reservation.status).where(Reservation.id == reservation_id)
        )
        # Sold in Redis: paid, even if Postgres does not have the payment yet.
        if status == ReservationStatus.CONFIRMED or await strategy.sold_in_redis([reservation_id]):
            raise AppError(
                code="RESERVATION_NOT_RELEASABLE",
                status=409,
                title="Reservation already paid",
                detail="A confirmed reservation cannot be released.",
            )
        # Otherwise RELEASED, EXPIRED, or overdue: the expiry worker returns that stock.


def reservation_not_found(reservation_id: uuid.UUID) -> AppError:
    return AppError(
        code="RESERVATION_NOT_FOUND",
        status=404,
        title="Reservation not found",
        detail=f"You have no reservation {reservation_id}.",
    )


def _sale_not_live() -> AppError:
    # Not a Rejection: a buyer who was a second early may retry with the same key (D28).
    return AppError(
        code="SALE_NOT_LIVE",
        status=409,
        title="Sale is not live",
        detail="Reservations are only accepted while the sale is running.",
    )


def _sold_out() -> Rejection:
    return Rejection(
        code="SOLD_OUT",
        status=409,
        title="Sold out",
        detail="Not enough units are available.",
    )
