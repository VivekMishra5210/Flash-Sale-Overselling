from dataclasses import replace

import pytest

from app.services.invariants import CheckStatus, SaleSnapshot, evaluate

HEALTHY = SaleSnapshot(
    total_units=100,
    per_customer_limit=1,
    available=60,
    held=30,
    sold=10,
    reservations=45,
    held_units=30,
    confirmed_units=10,
    confirmed_reservations=10,
    paid_orders=10,
    paid_orders_matched=10,
    captured_payments=10,
    customers_over_limit=0,
    ledger_available=60,
    ledger_held=30,
    ledger_sold=10,
    stored_successes=45,
    stored_successes_matched=45,
    stored_checkouts=20,
    stored_checkouts_matched=20,
)


def failed(snapshot: SaleSnapshot) -> set[str]:
    return {c.id for c in evaluate(snapshot) if c.status is CheckStatus.FAIL}


def test_healthy_sale_has_no_failures() -> None:
    assert failed(HEALTHY) == set()
    assert HEALTHY.oversold_units == 0


def test_oversell_is_caught_even_when_the_counters_add_up() -> None:
    lost_update = replace(
        HEALTHY,
        available=0,
        held=100,
        sold=0,
        held_units=150,
        confirmed_units=0,
        # The ledger recorded all 150 reservations.
        ledger_available=-50,
        ledger_held=150,
        ledger_sold=0,
    )
    assert failed(lost_update) == {"I1", "I2", "I5"}
    assert lost_update.oversold_units == 50


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"available": 61, "ledger_available": 61}, {"I2"}),  # the row does not add up
        ({"ledger_held": 29}, {"I5"}),  # a change without a ledger row
        ({"held_units": 31}, {"I2"}),  # a hold the counters do not know about
        ({"available": -1, "held": 91, "held_units": 91}, {"I1", "I3", "I5"}),
        ({"customers_over_limit": 2}, {"I6"}),
        ({"confirmed_reservations": 11}, {"I4"}),  # units given away without a paid order
        ({"paid_orders": 11}, {"I4"}),  # paid, but without units or payment
        ({"captured_payments": 11}, {"I4"}),  # money kept for an order that is not paid
        ({"stored_successes_matched": 44}, {"I7"}),  # two keys, one reservation
        ({"stored_checkouts_matched": 19}, {"I7"}),  # an answer that names no order
        (
            {"available": 0, "held": 0, "sold": 101, "held_units": 0, "confirmed_units": 101},
            {"I1", "I2", "I5"},
        ),
    ],
)
def test_each_violation_is_named(change: dict[str, int], expected: set[str]) -> None:
    assert failed(replace(HEALTHY, **change)) == expected
