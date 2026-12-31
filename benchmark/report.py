"""Writes docs/benchmarks.md, and the headline and table in README.md between its two markers, from
the newest complete result of benchmark/run_all.py.

    uv run python -m benchmark.report            # write both
    uv run python -m benchmark.report --check    # change nothing; fail if they are not up to date

Nobody edits these numbers by hand: --check runs in CI. No other text of this repository contains
numbers of the current benchmark; it links here instead.
"""

import argparse
import json
import statistics
import subprocess
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from benchmark import rules
from benchmark.chaos_stack import REPOSITORY
from benchmark.scenarios import (
    ALL,
    CORRECT,
    MOST_ERRORS,
    MOST_P95_S,
    ROUNDS,
    SCENARIOS,
    Scenario,
)

DOCUMENT = REPOSITORY / "docs" / "benchmarks.md"
README = REPOSITORY / "README.md"
START, END = "<!-- benchmarks:start -->", "<!-- benchmarks:end -->"
UNSTABLE_FROM = 1.5  # fastest / slowest
# What decides a result. If it has changed since, the numbers describe an older version.
MEASURED = (
    "app",
    "workers",
    "infra",
    "mock_payment",
    "uv.lock",
    "docker-compose.yml",
    "Dockerfile",
)
NOT_MEASURED = "not measured"


@dataclass(frozen=True, slots=True)
class Cell:
    """One strategy in one scenario: its valid runs, one per round."""

    runs: list[dict[str, Any]]
    complete: bool

    @property
    def verdict(self) -> str:
        """The worst run counts: one violation in three runs means violated."""
        if not self.complete:
            return NOT_MEASURED
        bad = [run for run in self.runs if run["violated"] or run["oversold"]]
        if not bad:
            return "correct"
        broken = sorted({name for run in bad for name in run["violated"]} or {"I1"})
        return f"**violated** ({', '.join(broken)}) in {len(bad)} of {len(self.runs)} runs"

    @property
    def correct(self) -> bool:
        return self.verdict == "correct"

    def worst(self, name: str) -> str:
        return f"{max(run[name] for run in self.runs):,}" if self.complete else NOT_MEASURED

    def middle(self, value: Callable[[dict[str, Any]], float]) -> float:
        return statistics.median(value(run) for run in self.runs)

    def rate(self) -> str:
        if not self.complete:
            return NOT_MEASURED
        return f"{self.middle(lambda run: run['per_second']):,.1f}{' ⚠' if self.unstable else ''}"

    @property
    def unstable(self) -> bool:
        rates = [run["per_second"] for run in self.runs]
        return bool(max(rates) > UNSTABLE_FROM * min(rates))

    def latency(self, which: str, of: str = "latency_ms") -> str:
        if not self.complete:
            return NOT_MEASURED
        return duration(self.middle(lambda run: run[of][which]))


def duration(milliseconds: float) -> str:
    if milliseconds >= 1000:
        return f"{milliseconds / 1000:.2f} s"
    return f"{milliseconds:.0f} ms" if milliseconds >= 10 else f"{milliseconds:.1f} ms"


def cell(result: dict[str, Any], scenario: str, strategy: str) -> Cell:
    runs = [
        run
        for run in result["runs"]
        if (run["scenario"], run["strategy"]) == (scenario, strategy) and not run["rejected"]
    ]
    return Cell(runs, len(runs) == result["rounds"])


def table(head: Sequence[str], rows: Sequence[Sequence[object]]) -> str:
    lines = [head, ["---"] * len(head), *rows]
    return "\n".join(f"| {' | '.join(str(value) for value in line)} |" for line in lines)


def _is_bad(answer: str) -> bool:
    """5xx or none at all. "503 STOCK_UNAVAILABLE" and "no answer: ..." in a burst, "reserve 503"
    and "reserve RequestError" in S2."""
    if answer.startswith("no answer"):
        return True
    words = answer.split()
    code = words[0] if words[0].isdigit() else words[1]
    return code.startswith("5") or not (code.isdigit() or code == "ok")


def _bad_answers(run: dict[str, Any]) -> int:
    return sum(count for answer, count in run["outcomes"].items() if _is_bad(answer))


def _contention(run: dict[str, Any]) -> str:
    """How long, or how often, the buyers of this run stood in each other's way."""
    server = run["server"]

    def mean(name: str) -> str:
        return duration(1000 * server[f"{name}_sum"] / server[f"{name}_count"])

    if run["strategy"] == "pessimistic" and server.get("lock_wait_seconds_count"):
        return f"row lock {mean('lock_wait_seconds')} on average"
    if run["strategy"] == "optimistic":
        return f"{server.get('version_conflicts_total', 0):,.0f} lost attempts"
    if run["strategy"] == "redis_lua" and server.get("acquire_lease_seconds_count"):
        return f"lease {mean('acquire_lease_seconds')} on average"
    return "-"


def headline(result: dict[str, Any]) -> str:
    """The worst runs, as in the table: naive in S1, the correct strategies in every scenario."""
    s1 = SCENARIOS["S1"]
    naive = cell(result, s1.id, "naive")
    said = f"was {NOT_MEASURED}"
    if naive.complete:
        said = f"oversold {naive.worst('oversold')} units in its worst run"
    cells = [
        cell(result, scenario.id, strategy)
        for scenario in SCENARIOS.values()
        for strategy in scenario.strategies
        if strategy in CORRECT
    ]
    most = max((run["oversold"] for found in cells for run in found.runs), default=0)
    if most:
        others = f"oversold up to {most:,}"
    elif all(found.complete for found in cells):
        others = "oversold none in any run"
    else:
        others = f"were {NOT_MEASURED} completely"
    return (
        f"**{s1.buyers:,} buyers at the same moment, {s1.units} units in stock: `naive` {said}, "
        f"and the {len(CORRECT)} correct strategies {others}.**"
    )


def readme_table(result: dict[str, Any]) -> str:
    rows = []
    for strategy in ALL:
        cells = {id_: cell(result, id_, strategy) for id_ in SCENARIOS}
        mine = [c for id_, c in cells.items() if strategy in SCENARIOS[id_].strategies]
        verdict = "yes" if all(c.correct for c in mine) else NOT_MEASURED
        if any(c.complete and not c.correct for c in mine):
            verdict = "**no**"
        s1, s3 = cells["S1"], cells["S3"]
        in_s3 = strategy in SCENARIOS["S3"].strategies
        rows.append(
            [
                f"`{strategy}`",
                verdict,
                s1.worst("oversold"),
                s3.worst("oversold") if in_s3 else "-",
                s1.rate(),
                s3.rate() if in_s3 else "-",
            ]
        )
    head = [
        "Strategy",
        "Always correct?",
        "Oversold, [1 container](docs/benchmarks.md#s1)",
        "Oversold, [3 containers](docs/benchmarks.md#s3)",
        "Answers/s, 1 container",
        "Answers/s, 3 containers",
    ]
    machine = result["machine"]
    note = (
        'All columns are from this burst; "always correct" counts every test in '
        "[docs/benchmarks.md](docs/benchmarks.md).\n"
        f"Speeds are the median of {result['rounds']} runs; for correctness the worst run counts. "
        "⚠ = the fastest run was more than 1.5 times as fast as the slowest. - = not tested.\n"
        f"Client, API, Postgres and Redis shared one laptop ({machine['cpu']}, "
        f"{machine['threads']} threads, {machine['memory_mb'] / 1024:.1f} GB for all of them). "
        "Compare the strategies with each other, not with other systems.\n"
        f"Source: [`{result['file']}`](benchmark/results/{result['file']}), commit "
        f"`{result['commit'][:7]}`."
    )
    return f"{headline(result)}\n\n{table(head, rows)}\n\n{note}"


def _users(result: dict[str, Any]) -> str:
    chosen = result["users"]["chosen"]
    return NOT_MEASURED if chosen is None else f"{chosen:,}"


def _scenario(result: dict[str, Any], scenario: Scenario) -> str:
    burst = bool(scenario.buyers)
    rows: list[list[object]] = []
    single: list[list[object]] = []
    for strategy in scenario.strategies:
        found = cell(result, scenario.id, strategy)
        row: list[object] = [f"`{strategy}`", found.verdict, found.worst("oversold")]
        row += [found.rate(), *(found.latency(p) for p in ("p50", "p95", "p99"))]
        if not burst:
            row.append(found.latency("p95", "journey_ms"))
        bad = max((_bad_answers(run) for run in found.runs), default=0)
        row.append(f"{bad:,}" if found.complete else NOT_MEASURED)
        rows.append(row)
        for run in found.runs:
            answers = ", ".join(f"{name}: {count:,}" for name, count in run["outcomes"].items())
            notes = ["killed or restarted: " + ", ".join(run["killed_containers"])] * bool(
                run["killed_containers"]
            )
            single.append(
                [
                    f"`{strategy}`",
                    run["round"] + 1,
                    f"{run['per_second']:,}",
                    duration(run["latency_ms"].get("p95", 0)),
                    duration(run["latency_ms"].get("max", 0)),
                    f"{run['promised']:,}",
                    ", ".join(run["violated"]) or "none",
                    answers,
                    f"API {sum(v for k, v in run['cores'].items() if k.startswith('api')):.2f}, "
                    f"Postgres {run['cores']['postgres']:.2f}, Redis {run['cores']['redis']:.2f}",
                    _contention(run),
                    "; ".join(notes) or "-",
                ]
            )
    what = "answers/s" if burst else "purchases/s"
    head = ["Strategy", "Result", "Oversold, worst run", what, "p50", "p95", "p99"]
    if not burst:
        head.append("p95 of a purchase")
    head.append("5xx or no answer, worst run")
    lines = [
        f'<a id="{scenario.id.lower()}"></a>',
        "",
        f"## {scenario.id}: {scenario.title}",
        "",
        table(head, rows),
        "",
        "<details><summary>Every valid run</summary>",
        "",
        table(
            ["Strategy", "Round", what, "p95", "Slowest", "Reservations", "Violated", "Answers",
             "Cores used", "Contention", "Containers"],
            single,
        ),
        "",
        "</details>",
    ]  # fmt: skip
    return "\n".join(lines)


def document(result: dict[str, Any]) -> str:
    machine = result["machine"]
    rejected = [
        [run["scenario"], f"`{run['strategy']}`", run["round"] + 1, "; ".join(run["rejected"])]
        for run in result["runs"]
        if run["rejected"]
    ]
    searched = [
        [
            f"`{run['strategy']}`",
            run["users"],
            f"{run['per_second']:,}",
            duration(run["latency_ms"].get("p95", 0)),
            f"{run['errors']:.2%}",
            "; ".join(run["rejected"]) or "counts",
        ]
        for run in result["users"]["runs"]
    ]
    valid = [run for run in result["runs"] if not run["rejected"]]
    clocks = [abs(r["evidence"]["clock_error"] or 0) for r in valid]
    others = [r["evidence"]["others_cpu"] for r in valid]
    free = {
        system: min(left)
        for system in ("linux", "windows")
        if (left := [m["least_free"] for r in valid if (m := r["memory_mb"][system])])
    }
    parts = [
        "# Benchmarks",
        "Generated by `make report` from "
        f"[`{result['file']}`](../benchmark/results/{result['file']}). Do not edit: CI compares "
        "this page with that file.",
        f"Measured from {result['started']} to {result['finished']} at commit "
        f"`{result['commit']}`, with version {result['rules_version']} of the "
        "[rules](../benchmark/rules.py). Repeat it with `make bench-all && make report`."
        + (
            f" It was interrupted and continued {len(result['continued'])} times "
            f"({', '.join(result['continued'])}); finished valid runs were kept, not repeated."
            if result["continued"]
            else ""
        ),
        "## How to read this\n\n"
        f"- Every strategy ran {result['rounds']} times in every scenario, in a different order "
        "each round. Speeds and times are the median of these runs. **For correctness the worst "
        "run counts.**\n"
        "- ⚠ marks a cell whose fastest run was more than 1.5 times as fast as its slowest.\n"
        "- In S1, S3 and S4 every buyer sends one request at the same moment, on a connection that "
        "is already open. A buyer's time is then mostly the time in the queue, so p95 shows how "
        "fast the queue is worked off. S2 shows what a buyer feels under steady load.\n"
        "- `naive` and `local_lock` are here to fail: `naive` always, `local_lock` as soon as "
        "there is more than one API container.\n"
        "- The payment gateway is a mock that answers at once. A real one would add its own time.\n"
        "- The load generator, all containers and Windows share one computer. The numbers compare "
        "the strategies with each other. They do not say what FlashGuard would reach on servers.\n"
        "- Times come from a clock that is not adjusted. Timers inside the containers can be up to "
        "10% slow on this laptop.",
        *(_scenario(result, scenario) for scenario in SCENARIOS.values()),
        "## Users in S2\n\n"
        "The most users with whom each strategy still had a p95 below "
        f"{MOST_P95_S:.0f} s for a reserve and fewer than {MOST_ERRORS:.0%} errors: "
        + (", ".join(f"`{k}` {v:,}" for k, v in result["users"]["most"].items()) or NOT_MEASURED)
        + f". The smallest of these, {_users(result)}, was used for all.\n\n"
        + table(["Strategy", "Users", "Purchases/s", "p95 reserve", "Errors", "Run"], searched),
        "## Rejected runs\n\n"
        + (
            table(["Scenario", "Strategy", "Round", "Reason"], rejected)
            if rejected
            else "None."
        )
        + "\n\nA run is only rejected for what happened to the computer or the client, never for "
        f"its result. Then it is repeated, at most {rules.REPEATS_PER_CELL} times per strategy "
        "and scenario.",
        "## Computer and settings\n\n"
        + table(["", ""], [[k.replace("_", " "), v] for k, v in machine.items()])
        + "\n\nSettings: "
        + ", ".join(f"`{k}={v}`" for k, v in result["settings"].items())
        + ". Rate of the client alone against a server that does nothing, per second: "
        + ", ".join(
            f"{'journeys' if k == 'journeys' else f'{int(k):,} buyers'} {statistics.median(v):,}"
            for k, v in result["client_ceilings"].items()
        )
        + f". During the runs that count, other programs used at most {max(others, default=0):.1%} "
        f"of the CPU, and the clock differed from that of Windows by at most "
        f"{max(clocks, default=0):.3%}. The least free memory during these runs: "
        + (", ".join(f"{k.capitalize()} {v:,} MB" for k, v in free.items()) or NOT_MEASURED)
        + ". It is recorded with every run and is no reason to reject one.",
    ]  # fmt: skip
    return "\n\n".join(parts) + "\n"


def newest_result(folder: Path) -> dict[str, Any] | None:
    """Complete, from committed code, with the rules of today."""
    for path in sorted(folder.glob("bench-*.json"), reverse=True):
        result: dict[str, Any] = json.loads(path.read_text())
        if (
            result["finished"]
            and not result["changed_files"]
            and result["rules_version"] == rules.VERSION
            and result["rounds"] == ROUNDS
            and set(result["only"]) == set(SCENARIOS)
            and set(result["strategies"]) == set(ALL)
        ):
            return result | {"file": path.name}
    return None


def with_table(readme: str, new_table: str) -> str:
    if readme.count(START) != 1 or readme.count(END) != 1:
        raise ValueError(f"README.md needs {START} and {END}, once each")
    before, rest = readme.split(START)
    _, after = rest.split(END)
    return f"{before}{START}\n{new_table}\n{END}{after}"


def changed_since(commit: str) -> list[str] | None:
    """What decides the results and is different now. None: this clone does not have the commit."""
    done = subprocess.run(
        ["git", "diff", "--name-only", commit, "--", *MEASURED],
        cwd=REPOSITORY, capture_output=True, text=True, check=False,
    )  # fmt: skip
    return done.stdout.split() if done.returncode == 0 else None


def main() -> int:
    parser = argparse.ArgumentParser(description="Write docs/benchmarks.md and the README table.")
    parser.add_argument("--check", action="store_true", help="only compare, for CI")
    args = parser.parse_args()
    result = newest_result(REPOSITORY / "benchmark" / "results")
    if result is None:
        sys.stderr.write("There is no complete result yet. Run `make bench-all`.\n")
        return 0 if args.check and not DOCUMENT.exists() else 1
    wanted = {DOCUMENT: document(result)}
    if README.exists():
        wanted[README] = with_table(README.read_text(), readme_table(result))
    wrong = [path for path, text in wanted.items() if not path.exists() or path.read_text() != text]
    names = ", ".join(str(path.relative_to(REPOSITORY)) for path in wrong)
    if args.check:
        if wrong:
            sys.stderr.write(f"{names}: not what {result['file']} says. Run `make report`.\n")
        changed = changed_since(result["commit"])
        if changed is None:
            sys.stdout.write(f"note: commit {result['commit'][:7]} is not in this clone\n")
        elif changed:
            sys.stdout.write(
                f"note: changed since the measurement at {result['commit'][:7]}: "
                f"{', '.join(changed)}\n"
            )
        return 1 if wrong else 0
    for path in wrong:
        path.write_text(wanted[path])
    sys.stdout.write(f"{result['file']}: {names or 'everything is up to date'}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
