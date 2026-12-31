"""docs/benchmarks.md and the README table say what the result file says, and nothing better."""

import copy
import json
import re
import sys
from pathlib import Path
from typing import Any

import pytest

from benchmark import report, rules
from benchmark.burst import Answer, strict_findings
from benchmark.report import (
    END,
    START,
    cell,
    document,
    headline,
    newest_result,
    readme_table,
    with_table,
)
from benchmark.scenarios import ALL, SCENARIOS


def a_run(scenario: str, strategy: str, round_: int, **changes: Any) -> dict[str, Any]:
    journey = scenario == "S2"
    return {
        "scenario": scenario, "strategy": strategy, "round": round_,
        "per_second": 100.0 + 10 * round_,
        "latency_ms": {"p50": 5.04, "p95": 1000.0 * (round_ + 1), "p99": 3000.0, "max": 4000.0},
        "journey_ms": {"p95": 77.0},
        "outcomes": {"reserve ok": 9} if journey else {"201": 100, "409 SOLD_OUT": 1900},
        "promised": 100, "oversold": 0, "violated": [], "killed_containers": [], "rejected": [],
        "cores": {"api": 1.0, "api_b": 0.5, "postgres": 0.2, "redis": 0.1},
        "server": {"lock_wait_seconds_sum": 10.0, "lock_wait_seconds_count": 2000,
                   "acquire_lease_seconds_sum": 1.0, "acquire_lease_seconds_count": 1000,
                   "version_conflicts_total": 1500.0},
        "evidence": {"clock_error": 0.00001, "others_cpu": 0.06},
        "memory_mb": {"linux": {"total": 7578, "least_free": 3000 + round_}, "windows": None},
        **changes,
    }  # fmt: skip


@pytest.fixture
def result() -> dict[str, Any]:
    return {
        "file": "bench-20270101T000000Z.json", "commit": "abcdef0123456789", "changed_files": [],
        "rules_version": rules.VERSION, "started": "s", "finished": "f", "continued": [],
        "rounds": 3,
        "only": sorted(SCENARIOS), "strategies": list(ALL), "settings": {"DB_POOL_SIZE": "20"},
        "machine": {"cpu": "A CPU", "threads": 16, "memory_mb": 7578},
        "client_ceilings": {"2000": [1.0, 5000.0, 9000.0], "journeys": [2.0]},
        "users": {"chosen": 25, "most": {"atomic": 25}, "runs": []},
        "runs": [
            a_run(scenario.id, strategy, round_)
            for scenario in SCENARIOS.values()
            for strategy in scenario.strategies
            for round_ in (0, 1, 2)
        ],
    }  # fmt: skip


def change(result: dict[str, Any], scenario: str, strategy: str, round_: int, **to: Any) -> None:
    [run] = [
        run
        for run in result["runs"]
        if (run["scenario"], run["strategy"], run["round"]) == (scenario, strategy, round_)
    ]
    run.update(to)


def row(table: str, strategy: str) -> list[str]:
    [line] = [line for line in table.splitlines() if line.startswith(f"| `{strategy}`")]
    return [value.strip() for value in line.strip("|").split("|")]


def test_the_least_free_memory_is_stated(result: dict[str, Any]) -> None:
    assert "least free memory during these runs: Linux 3,000 MB." in document(result)
    windows = {"linux": None, "windows": {"total": 15655, "least_free": 512}}
    change(result, "S1", "atomic", 1, memory_mb=windows)
    assert "Linux 3,000 MB, Windows 512 MB." in document(result)


def test_an_interruption_is_stated(result: dict[str, Any]) -> None:
    assert "interrupted" not in document(result)
    assert "continued 2 times (noon, one)" in document(result | {"continued": ["noon", "one"]})


def test_the_median_for_speed(result: dict[str, Any]) -> None:
    change(result, "S1", "atomic", 0, per_second=140.0)
    found = cell(result, "S1", "atomic")
    assert found.rate() == "120.0"  # of 140, 110, 120
    assert found.latency("p95") == "2.00 s"
    assert found.latency("p50") == "5.0 ms"


def test_the_worst_run_for_correctness(result: dict[str, Any]) -> None:
    assert row(readme_table(result), "atomic")[1:4] == ["yes", "0", "0"]
    change(result, "S1", "atomic", 1, violated=["I1", "I5"], oversold=1234)
    assert row(readme_table(result), "atomic")[1:4] == ["**no**", "1,234", "0"]
    assert "**violated** (I1, I5) in 1 of 3 runs" in document(result)


def test_a_violation_in_any_scenario_reaches_the_readme(result: dict[str, Any]) -> None:
    change(result, "S4", "redis_lua", 2, violated=["I7"])
    assert row(readme_table(result), "redis_lua")[1] == "**no**"


def test_a_missing_run_is_not_measured_and_never_filled_in(result: dict[str, Any]) -> None:
    change(result, "S1", "atomic", 1, rejected=["the computer ran on its battery"])
    cells = row(readme_table(result), "atomic")
    assert cells[1:3] == ["not measured"] * 2
    assert cells[4] == "not measured"
    text = document(result)
    assert "| S1 | `atomic` | 2 | the computer ran on its battery |" in text
    # What was measured is enough to say no.
    change(result, "S3", "atomic", 0, violated=["I1"])
    assert row(readme_table(result), "atomic")[1] == "**no**"


def test_the_headline_says_what_the_worst_runs_did(result: dict[str, Any]) -> None:
    change(result, "S1", "naive", 1, oversold=1234)
    assert "`naive` oversold 1,234 units in its worst run" in headline(result)
    assert "the 4 correct strategies oversold none in any run." in headline(result)
    assert headline(result) in readme_table(result)
    change(result, "S4", "optimistic", 2, rejected=["battery"])
    assert "strategies were not measured completely" in headline(result)
    change(result, "S4", "redis_lua", 0, oversold=3)
    assert "strategies oversold up to 3." in headline(result)
    change(result, "S1", "naive", 0, rejected=["battery"])
    assert "`naive` was not measured" in headline(result)


def test_unstable_cells_are_marked(result: dict[str, Any]) -> None:
    assert "⚠" not in cell(result, "S1", "naive").rate()
    change(result, "S1", "naive", 0, per_second=79.9)
    assert cell(result, "S1", "naive").rate() == "110.0 ⚠"


def test_what_was_not_tested_is_a_dash(result: dict[str, Any]) -> None:
    assert row(readme_table(result), "naive")[3:] == ["-", "110.0", "-"]


@pytest.mark.parametrize(
    ("answer", "bad"),
    [
        ("201", False), ("409 SOLD_OUT", False), ("409 RESERVATION_CONFLICT", False),
        ("503 STOCK_UNAVAILABLE", True), ("502", True), ("no answer: TimeoutError", True),
        ("reserve ok", False), ("reserve 409", False), ("checkout 503", True),
        ("pay RequestError", True),
    ],
)  # fmt: skip
def test_which_answers_are_failures(answer: str, bad: bool) -> None:
    assert report._is_bad(answer) is bad


def test_every_run_is_in_the_document(result: dict[str, Any]) -> None:
    for number, run in enumerate(result["runs"]):
        run["per_second"] = 1000.5 + number
    text = document(result)
    for run in result["runs"]:
        assert f"| {run['per_second']:,} |" in text
    for anchor in re.findall(r"docs/benchmarks\.md#(\w+)", readme_table(result)):
        assert f'<a id="{anchor}"></a>' in text


def test_contention_is_shown_for_the_strategy_that_has_it(result: dict[str, Any]) -> None:
    text = document(result)
    for strategy, said in (
        ("pessimistic", "row lock 5.0 ms on average"),
        ("optimistic", "1,500 lost attempts"),
        ("redis_lua", "lease 1.0 ms on average"),
    ):
        lines = [line for line in text.splitlines() if said in line]
        assert lines
        assert all(f"`{strategy}`" in line for line in lines)


def test_only_a_complete_committed_result_with_the_rules_of_today(
    result: dict[str, Any], tmp_path: Path
) -> None:
    def save(name: str, **changes: Any) -> None:
        (tmp_path / name).write_text(json.dumps({**result, **changes}))

    assert newest_result(tmp_path) is None
    save("trial-5.json")
    save("bench-4.json", finished=None)
    save("bench-3.json", changed_files=[" M app/main.py"])
    save("bench-2.json", rules_version=rules.VERSION + 1)
    save("bench-1b.json", only=["S1"])
    save("bench-1c.json", rounds=1)
    assert newest_result(tmp_path) is None
    save("bench-0.json")
    save("bench-1.json")
    found = newest_result(tmp_path)
    assert found is not None
    assert found["file"] == "bench-1.json"


def test_the_readme_keeps_everything_outside_the_markers() -> None:
    old = f"# Title\n{START}\nold\n{END}\nmore\n"
    assert with_table(old, "new") == f"# Title\n{START}\nnew\n{END}\nmore\n"
    for broken in ("no markers", old + START, f"{START} only"):
        with pytest.raises(ValueError, match="once each"):
            with_table(broken, "new")


@pytest.fixture
def repository(result: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "benchmark" / "results"
    folder.mkdir(parents=True)
    (tmp_path / "docs").mkdir()
    (folder / "bench-1.json").write_text(json.dumps(result))
    (tmp_path / "README.md").write_text(f"# F\n{START}\n{END}\n")
    monkeypatch.setattr(report, "REPOSITORY", tmp_path)
    monkeypatch.setattr(report, "README", tmp_path / "README.md")
    monkeypatch.setattr(report, "DOCUMENT", tmp_path / "docs" / "benchmarks.md")
    return tmp_path


def run_report(monkeypatch: pytest.MonkeyPatch, *arguments: str) -> int:
    monkeypatch.setattr(sys, "argv", ["report", *arguments])
    return report.main()


def test_a_changed_number_fails_the_check(
    repository: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert run_report(monkeypatch, "--check") == 1  # nothing written yet
    assert run_report(monkeypatch) == 0
    assert run_report(monkeypatch, "--check") == 0
    for path in (repository / "README.md", repository / "docs" / "benchmarks.md"):
        text = path.read_text()
        assert "110.0" in text
        path.write_text(text.replace("110.0", "910.0", 1))
        assert run_report(monkeypatch, "--check") == 1
        path.write_text(text)
    # A number changed at the source is noticed too.
    source = repository / "benchmark" / "results" / "bench-1.json"
    content = json.loads(source.read_text())
    better = copy.deepcopy(content)
    for run in better["runs"]:
        run["per_second"] *= 2
    source.write_text(json.dumps(better))
    assert run_report(monkeypatch, "--check") == 1


def test_a_document_without_a_result_fails(
    repository: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (repository / "benchmark" / "results" / "bench-1.json").unlink()
    assert run_report(monkeypatch, "--check") == 0  # before the first measurement
    (repository / "docs" / "benchmarks.md").write_text("fast!")
    assert run_report(monkeypatch, "--check") == 1


# --- benchmark.burst --strict ---

SOLD, OUT = Answer("201", "r"), Answer("409 SOLD_OUT")
CONFLICT, BUSY = Answer("409 RESERVATION_CONFLICT"), Answer("503 STOCK_UNAVAILABLE")


@pytest.mark.parametrize(
    ("strategy", "answers", "given_away", "complaint"),
    [
        ("atomic", [[SOLD], [SOLD], [OUT]], 2, None),
        ("atomic", [[SOLD], [OUT], [OUT]], 1, "1 units were given away, not 2"),
        ("atomic", [[BUSY], [BUSY], [BUSY]], 0, "without a final answer"),
        ("atomic", [[SOLD], [SOLD], [BUSY]], 2, "without a final answer"),
        ("atomic", [[SOLD], [SOLD], [CONFLICT]], 2, "without a final answer"),
        ("atomic", [[SOLD], [SOLD], [Answer("no response: X")]], 2, "without a final answer"),
        ("atomic", [[SOLD, BUSY], [SOLD], [OUT]], 2, None),  # one copy got its answer
        ("atomic", [[SOLD, OUT], [SOLD], [OUT]], 2, "two different answers"),
        ("atomic", [[SOLD], [SOLD], [SOLD]], 3, "3 units were given away, not 2"),
        ("optimistic", [[SOLD], [CONFLICT], [OUT]], 1, None),
        ("optimistic", [[SOLD], [OUT], [OUT]], 1, "1 units were given away"),
        ("optimistic", [[SOLD], [SOLD], [SOLD], [CONFLICT]], 3, "3 units were given away"),
    ],
)
def test_strict_findings(
    strategy: str, answers: list[list[Answer]], given_away: int, complaint: str | None
) -> None:
    found = strict_findings(strategy, answers, units=2, given_away=given_away)
    if complaint is None:
        assert found == []
    else:
        assert complaint in " ".join(found)
