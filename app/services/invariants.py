"""The invariant checks (docs/architecture.md). The only implementation: the admin endpoint, the
`benchmark/invariant.py` CLI, the burst and the tests all use it.

With `redis_lua`, Postgres shows an earlier moment until the event stream is empty. Checks that
compare counters with rows are only meaningful then; R1 says whether both stores agree.

The counters alone cannot reveal the naive bug: a lost update leaves a row that still adds up. So
the counters are compared with the `reservations` rows, which record what buyers were promised.
"""

import uuid
from dataclasses import dataclass
from enum import StrEnum

from sqlalchemy import ColumnElement, Uuid, cast, func, select, true
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute

from app.db.models import (
    IdempotencyKey,
    Inventory,
    InventoryLedger,
    LedgerEvent,
    Order,
    OrderStatus,
    Payment,
    PaymentStatus,
    Reservation,
    ReservationStatus,
    Sale,
    counts_towards_limit,
)
from app.strategies.base import InventoryStrategy, RedisState, StockUnavailable


class CheckStatus(StrEnum):
    PASS = "pass"
    FAIL = "fail"


@dataclass(frozen=True, slots=True)
class InvariantCheck:
    id: str
    name: str
    status: CheckStatus
    detail: str


@dataclass(frozen=True, slots=True)
class SaleSnapshot:
    total_units: int
    per_customer_limit: int
    available: int
    held: int
    sold: int
    # From the reservations table:
    reservations: int  # rows of any status
    held_units: int
    confirmed_units: int
    confirmed_reservations: int
    customers_over_limit: int  # overdue holds do not count
    # From orders and payments. `matched`: with a CONFIRMED reservation of the same
    # customer and exactly one captured payment, of the order's amount.
    paid_orders: int
    paid_orders_matched: int
    captured_payments: int
    # Sums of the sale's inventory_ledger deltas:
    ledger_available: int
    ledger_held: int
    ledger_sold: int
    # Idempotency keys that stored a reservation (201), and how many different reservations of the
    # same customer they name:
    stored_successes: int
    stored_successes_matched: int
    # The same for checkout answers and orders. Several keys may name one order: a hold has one
    # order however often it is checked out.
    stored_checkouts: int
    stored_checkouts_matched: int
    # redis_lua: holds that Redis sold but whose payment is not recorded. Normally only for a
    # moment; one that stays is waiting for the provider to repeat its webhook.
    interrupted_payments: int = 0

    @property
    def promised_units(self) -> int:
        return self.held_units + self.confirmed_units

    @property
    def oversold_units(self) -> int:
        return max(0, max(self.promised_units, self.sold) - self.total_units)


@dataclass(frozen=True, slots=True)
class InvariantReport:
    sale_id: uuid.UUID
    snapshot: SaleSnapshot
    checks: list[InvariantCheck]
    redis: RedisState | None = None

    @property
    def ok(self) -> bool:
        return all(check.status is CheckStatus.PASS for check in self.checks)


def check(id_: str, name: str, passed: bool, detail: str) -> InvariantCheck:
    return InvariantCheck(id_, name, CheckStatus.PASS if passed else CheckStatus.FAIL, detail)


def compare_with_redis(s: SaleSnapshot, redis: RedisState | None) -> InvariantCheck:
    """`redis` is None if it could not be read."""
    name = "Redis and Postgres agree"
    if redis is None:
        return check("R1", name, False, "Redis did not answer, or does not have this sale")
    in_redis = (redis.available, redis.held, redis.sold)
    in_postgres = (s.available, s.held, s.sold)
    return check(
        "R1",
        name,
        in_redis == in_postgres and redis.waiting_events == 0,
        "available, held, sold: Redis {}, {}, {}; Postgres {}, {}, {}; {} events waiting".format(
            *in_redis, *in_postgres, redis.waiting_events
        ),
    )


def evaluate(s: SaleSnapshot) -> list[InvariantCheck]:

    row_sum = s.available + s.held + s.sold
    return [
        check(
            "I1",
            "No oversell",
            s.oversold_units == 0,
            f"{s.promised_units} units promised (held + confirmed reservations), "
            f"{s.sold} sold, {s.total_units} exist; oversold by {s.oversold_units}",
        ),
        check(
            "I2",
            "Conservation",
            row_sum == s.total_units and s.held == s.held_units and s.sold == s.confirmed_units,
            f"counters {s.available} + {s.held} + {s.sold} = {row_sum} (total {s.total_units}); "
            f"held {s.held} vs {s.held_units} in reservations, "
            f"sold {s.sold} vs {s.confirmed_units} confirmed",
        ),
        check(
            "I3",
            "Non-negative",
            min(s.available, s.held, s.sold) >= 0,
            f"available {s.available}, held {s.held}, sold {s.sold}",
        ),
        # The database itself refuses a second order for a reservation and a second captured payment
        # for an order. This checks the rest: who has paid has the units, and the other way round.
        check(
            "I4",
            "One-to-one",
            s.paid_orders
            == s.paid_orders_matched
            == s.confirmed_reservations
            == s.captured_payments,
            f"{s.paid_orders} paid orders, {s.paid_orders_matched} of them with a confirmed "
            f"reservation and one captured payment of the right amount; "
            f"{s.confirmed_reservations} confirmed reservations, "
            f"{s.captured_payments} captured payments",
        ),
        check(
            "I5",
            "Ledger matches state",
            (s.ledger_available, s.ledger_held, s.ledger_sold) == (s.available, s.held, s.sold),
            f"ledger replay gives available {s.ledger_available}, held {s.ledger_held}, "
            f"sold {s.ledger_sold}",
        ),
        check(
            "I6",
            "Per-customer limit",
            s.customers_over_limit == 0,
            f"{s.customers_over_limit} customers above the limit of {s.per_customer_limit}",
        ),
        # Only what the data can show. That a repeated request has no further effect is proven by
        # tests/concurrency/test_idempotency.py.
        check(
            "I7",
            "Idempotency",
            s.stored_successes == s.stored_successes_matched
            and s.stored_checkouts == s.stored_checkouts_matched,
            f"{s.stored_successes} stored reservations name {s.stored_successes_matched} different "
            f"existing ones; {s.stored_checkouts_matched} of {s.stored_checkouts} stored checkouts "
            f"name an existing order",
        ),
    ]


async def check_sale(
    session: AsyncSession, sale_id: uuid.UUID, strategy: InventoryStrategy | None = None
) -> InvariantReport | None:
    """None if the sale (or its inventory row) does not exist. With a strategy that keeps its stock
    in Redis, Redis is compared too."""
    per_customer = (
        select(func.sum(Reservation.quantity).label("units"))
        .where(Reservation.sale_id == sale_id, counts_towards_limit())
        .group_by(Reservation.customer_id)
        .subquery()
    )

    def units(status: ReservationStatus) -> ColumnElement[int]:
        return func.coalesce(func.sum(Reservation.quantity).filter(Reservation.status == status), 0)

    totals = (
        select(
            func.count().label("reservations"),
            units(ReservationStatus.HELD).label("held_units"),
            units(ReservationStatus.CONFIRMED).label("confirmed_units"),
            func.count()
            .filter(Reservation.status == ReservationStatus.CONFIRMED)
            .label("confirmed_reservations"),
        )
        .where(Reservation.sale_id == sale_id)
        .subquery()
    )

    def replayed(delta: InstrumentedAttribute[int]) -> ColumnElement[int]:
        return func.coalesce(func.sum(delta), 0)

    ledger = (
        select(
            replayed(InventoryLedger.delta_available).label("ledger_available"),
            replayed(InventoryLedger.delta_held).label("ledger_held"),
            replayed(InventoryLedger.delta_sold).label("ledger_sold"),
        )
        .where(InventoryLedger.sale_id == sale_id)
        .subquery()
    )
    # Two endpoints store a 201: reserve, and checkout, whose answer names its reservation.
    is_checkout = IdempotencyKey.response_body.has_key("reservation_id")
    stored = (
        select(
            func.count().label("stored_successes"),
            func.count(Reservation.id.distinct()).label("stored_successes_matched"),
        )
        .select_from(IdempotencyKey)
        .outerjoin(
            Reservation,
            (Reservation.id == cast(IdempotencyKey.response_body["id"].astext, Uuid))
            & (Reservation.sale_id == IdempotencyKey.sale_id)
            & (Reservation.customer_id == IdempotencyKey.customer_id),
        )
        .where(IdempotencyKey.sale_id == sale_id, IdempotencyKey.response_code == 201, ~is_checkout)
        .subquery()
    )
    checkouts = (
        select(
            func.count().label("stored_checkouts"),
            func.count(Order.id).label("stored_checkouts_matched"),
        )
        .select_from(IdempotencyKey)
        .outerjoin(
            Order,
            (Order.id == cast(IdempotencyKey.response_body["id"].astext, Uuid))
            & (Order.sale_id == IdempotencyKey.sale_id)
            & (Order.customer_id == IdempotencyKey.customer_id)
            & (Order.provider_order_id == IdempotencyKey.response_body["provider_order_id"].astext),
        )
        .where(IdempotencyKey.sale_id == sale_id, IdempotencyKey.response_code == 201, is_checkout)
        .subquery()
    )
    captured = (
        select(
            Payment.order_id,
            func.count().label("payments"),
            func.sum(Payment.amount_paise).label("amount_paise"),
        )
        .join(Order, Order.id == Payment.order_id)
        .where(Order.sale_id == sale_id, Payment.status == PaymentStatus.CAPTURED)
        .group_by(Payment.order_id)
        .subquery()
    )
    is_paid = Order.status == OrderStatus.PAID
    paid = (
        select(
            func.count().filter(is_paid).label("paid_orders"),
            func.count()
            .filter(
                is_paid,
                Reservation.status == ReservationStatus.CONFIRMED,
                Reservation.customer_id == Order.customer_id,
                captured.c.payments == 1,
                captured.c.amount_paise == Order.amount_paise,
            )
            .label("paid_orders_matched"),
            func.coalesce(func.sum(captured.c.payments), 0).label("captured_payments"),
        )
        .select_from(Order)
        .join(Reservation, Reservation.id == Order.reservation_id)
        .outerjoin(captured, captured.c.order_id == Order.id)
        .where(Order.sale_id == sale_id)
        .subquery()
    )
    over_limit = (
        select(func.count())
        .select_from(per_customer)
        .where(per_customer.c.units > Sale.per_customer_limit)
        .correlate(Sale)
        .scalar_subquery()
    )
    interrupted = (
        select(func.count())
        .select_from(InventoryLedger)
        .join(Reservation, Reservation.id == InventoryLedger.reservation_id)
        .where(
            InventoryLedger.sale_id == sale_id,
            InventoryLedger.event_type == LedgerEvent.SOLD,
            Reservation.status != ReservationStatus.CONFIRMED,
        )
        .scalar_subquery()
    )
    # One statement = one snapshot, so counters and reservations are read at the same instant even
    # while buyers are active (READ COMMITTED takes a new snapshot for every statement).
    statement = (
        select(
            Sale.total_units,
            Sale.per_customer_limit,
            Inventory.available,
            Inventory.held,
            Inventory.sold,
            totals.c.reservations,
            totals.c.held_units,
            totals.c.confirmed_units,
            totals.c.confirmed_reservations,
            paid.c.paid_orders,
            paid.c.paid_orders_matched,
            paid.c.captured_payments,
            over_limit.label("customers_over_limit"),
            ledger.c.ledger_available,
            ledger.c.ledger_held,
            ledger.c.ledger_sold,
            stored.c.stored_successes,
            stored.c.stored_successes_matched,
            checkouts.c.stored_checkouts,
            checkouts.c.stored_checkouts_matched,
            interrupted.label("interrupted_payments"),
        )
        .join(Inventory, Inventory.sale_id == Sale.id)
        .join(totals, true())
        .join(ledger, true())
        .join(stored, true())
        .join(checkouts, true())
        .join(paid, true())
        .where(Sale.id == sale_id)
    )
    redis = None
    async with session.begin():
        row = (await session.execute(statement)).one_or_none()
        if row is None:
            return None
        snapshot = SaleSnapshot(**row._mapping)
        checks = evaluate(snapshot)
        if strategy is not None and strategy.in_redis:
            try:
                redis = await strategy.redis_state(session, sale_id)
            except StockUnavailable:
                redis = None
            checks.append(compare_with_redis(snapshot, redis))
    return InvariantReport(sale_id=sale_id, snapshot=snapshot, checks=checks, redis=redis)
