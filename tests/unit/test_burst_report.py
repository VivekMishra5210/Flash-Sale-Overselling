import uuid

from app.schemas.admin import InvariantsResponse, RuntimeConfig, SnapshotOut
from benchmark.burst import Answer, format_report, mixed_answers


def render(
    outcomes: dict[str, int],
    *,
    delay_ms: int = 0,
    reservations: int = 150,
    strategy: str = "naive",
    conflicts: tuple[int, int] | None = None,
    retries: tuple[int, int] | None = None,
) -> list[str]:
    """`conflicts` and `retries` are the server's counters (before, after) the burst."""
    after = InvariantsResponse(
        sale_id=uuid.uuid4(),
        ok=False,
        snapshot=SnapshotOut(
            total_units=100,
            per_customer_limit=1,
            available=0,
            held=100,
            sold=0,
            reservations=reservations,
            held_units=reservations,
            confirmed_units=0,
            confirmed_reservations=0,
            paid_orders=0,
            paid_orders_matched=0,
            captured_payments=0,
            customers_over_limit=0,
            ledger_available=0,
            ledger_held=100,
            ledger_sold=0,
            stored_successes=reservations,
            stored_successes_matched=reservations,
            stored_checkouts=0,
            stored_checkouts_matched=0,
            promised_units=reservations,
            oversold_units=50,
        ),
        checks=[],
        runtime=RuntimeConfig(
            strategy=strategy,
            db_pool_size=7,
            naive_race_delay_ms=delay_ms,
            conflicts=conflicts[1] if conflicts else None,
            retries=retries[1] if retries else None,
        ),
    )
    before = after.model_copy(
        update={
            "runtime": after.runtime.model_copy(
                update={
                    "conflicts": conflicts[0] if conflicts else None,
                    "retries": retries[0] if retries else None,
                }
            )
        }
    )
    answers = [
        [Answer(outcome, str(uuid.uuid4()) if outcome == "201" else None)]
        for outcome, count in outcomes.items()
        for _ in range(count)
    ]
    report = format_report(answers, 1.5, before, after)
    return [" ".join(line.split()) for line in report.splitlines()]


def test_report_separates_conflicts_from_other_errors() -> None:
    lines = render(
        {
            "201": 150,
            "409 SOLD_OUT": 30,
            "409 CUSTOMER_LIMIT_REACHED": 5,
            "500 INTERNAL_ERROR": 10,
            "no response: ConnectError": 5,
        }
    )
    for expected in (
        "units 100",
        "requests sent 200 (each 1x)",
        "201 Created 150",
        "409 SOLD_OUT 30",
        "409 CUSTOMER_LIMIT_REACHED 5",
        "409 RESERVATION_CONFLICT 0",
        "version conflicts n/a (this strategy never retries)",
        "retries n/a (this strategy never retries)",
        "other errors 15",
        "500 INTERNAL_ERROR 10",
        "no response: ConnectError 5",
        "reservations created 150 (rows in Postgres)",
        "oversold 50 units",
        "DB_POOL_SIZE 7 (max concurrent transactions per container)",
        "NAIVE_RACE_DELAY_MS off",
    ):
        assert expected in lines
    assert not any("NOTE" in line for line in lines)


def test_report_shows_delay_and_count_mismatch() -> None:
    lines = render({"201": 149}, delay_ms=50)
    assert "NAIVE_RACE_DELAY_MS ON (50 ms)" in lines
    assert "NOTE: the 201 answers name 149 reservations but 150 exist." in lines


def test_report_counts_only_this_bursts_retries() -> None:
    lines = render(
        {"201": 150, "409 RESERVATION_CONFLICT": 4},
        strategy="optimistic",
        conflicts=(100, 130),
        retries=(90, 116),
    )
    for expected in ("409 RESERVATION_CONFLICT 4", "version conflicts 30", "retries 26"):
        assert expected in lines


def test_copies_of_a_request_must_agree() -> None:
    first, second = Answer("201", "r1"), Answer("201", "r2")
    replay = Answer("201", "r1", replayed=True)
    sold_out, conflict = Answer("409 SOLD_OUT"), Answer("409 RESERVATION_CONFLICT")
    assert mixed_answers([[first, replay], [sold_out, sold_out], [conflict, second]]) == 0
    assert mixed_answers([[first, second], [first, sold_out]]) == 2
