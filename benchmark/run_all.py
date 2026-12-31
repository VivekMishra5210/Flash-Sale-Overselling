"""All scenarios with all their strategies, three rounds: the numbers of docs/benchmarks.md.

    uv run python -m benchmark.run_all                     # about two hours; nothing else may run
    uv run python -m benchmark.run_all --resume FILE       # go on after an interruption
    uv run python -m benchmark.run_all --rounds 1 --only S1 --strategies naive atomic --try

It runs against the stack of benchmark/chaos.py, never the dev stack. Every run is written to
benchmark/results/bench-<time>.json as soon as it is over, whatever it says. Whether it counts is
decided by benchmark/rules.py. A valid run is never repeated, not even after an interruption: only
the run that was cut off, of which nothing was written, is made again.

--try accepts uncommitted changes and writes to a trial-*.json, which benchmark/report.py ignores.
"""

import argparse
import asyncio
import json
import os
import statistics
import subprocess
import sys
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from app.db.session import create_engine, create_sessionmaker
from benchmark import rules
from benchmark.chaos import DATABASE_URL, migrate
from benchmark.chaos_stack import REPOSITORY, ChaosStack
from benchmark.load import stampede
from benchmark.machine import Machine, describe
from benchmark.scale import constant_answer
from benchmark.scenarios import (
    ALL,
    CLIENT_PROCESSES,
    HOST,
    ROUNDS,
    S1,
    S2,
    SCENARIOS,
    SETTINGS,
    USERS_TRIAL_S,
    USERS_TRIED,
    Scenario,
    Stand,
    journeys,
    users_are_too_many,
)

FORMAT = 1
QUIET_BELOW, QUIET_FOR_S, PATIENCE_S = 0.10, 5, 300
RESULTS = REPOSITORY / "benchmark" / "results"
BEFORE_YOU_START = """\
Before a full run: plug the computer in, switch off sleep, close other programs, leave it alone.
This script checks that, and does not change any setting of your computer.
"""
JOURNEY_ANSWER = '{"id":"x","provider_order_id":"x","status":"captured"}'


def git(*arguments: str) -> str:
    return subprocess.run(
        ["git", *arguments], cwd=REPOSITORY, capture_output=True, text=True, check=True
    ).stdout.strip()


def uncommitted() -> str:
    """Results are written while this runs, so they do not count."""
    return git("status", "--porcelain", "--", ".", ":!benchmark/results")


def order_of(round_: int, strategies: tuple[str, ...] = ALL) -> tuple[str, ...]:
    """A different one in every round, so that a slow hour does not hit always the same."""
    first = 2 * round_ % len(strategies)
    return strategies[first:] + strategies[:first]


class Record:
    """The result file. Written after every run, as a whole or not at all."""

    def __init__(self, path: Path, content: dict[str, Any]) -> None:
        self.path, self.content = path, content

    @property
    def runs(self) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = self.content["runs"]
        return found

    def save(self) -> None:
        """On the disk when this returns, so that not even a crash of the computer takes it away."""
        part = self.path.with_suffix(".part")
        with part.open("w") as file:
            file.write(json.dumps(self.content, indent=1) + "\n")
            file.flush()
            os.fsync(file.fileno())
        part.rename(self.path)
        folder = os.open(self.path.parent, os.O_RDONLY)
        try:
            os.fsync(folder)
        finally:
            os.close(folder)

    def has(self, scenario: str, strategy: str, round_: int) -> bool:
        return any(
            not run["rejected"]
            and (run["scenario"], run["strategy"], run["round"]) == (scenario, strategy, round_)
            for run in self.runs
        )

    def rejected(self, scenario: str, strategy: str) -> int:
        return sum(
            bool(run["rejected"]) and (run["scenario"], run["strategy"]) == (scenario, strategy)
            for run in self.runs
        )


async def ceilings(
    machine: Machine, found: dict[str, list[float]], save: Callable[[], None]
) -> None:
    """What the client reaches against an nginx that does nothing. Adds to `found` what is missing
    of three times each."""
    with constant_answer() as url:
        port = int(url.rsplit(":", 1)[1])
        await asyncio.sleep(1)
        for buyers in sorted({s.buyers for s in SCENARIOS.values() if s.buyers}):
            reached = found.setdefault(str(buyers), [])
            while len(reached) < 3:
                machine.wait_until_quiet(QUIET_BELOW, 2, PATIENCE_S)
                result = await asyncio.to_thread(
                    stampede, HOST, port, uuid.uuid4(), buyers, CLIENT_PROCESSES
                )
                if set(result.outcomes) != {"409 SOLD_OUT"}:
                    raise RuntimeError(f"the client is not reliable: {result.outcomes}")
                reached.append(round(result.per_second, 1))
                save()
    with constant_answer(f"201 '{JOURNEY_ANSWER}'") as url:
        port = int(url.rsplit(":", 1)[1])
        await asyncio.sleep(1)
        short = replace(S2, ramp_s=6, measured_s=8)
        reached = found.setdefault("journeys", [])
        while len(reached) < 3:
            machine.wait_until_quiet(QUIET_BELOW, 2, PATIENCE_S)
            run = await asyncio.to_thread(journeys, port, uuid.uuid4(), 100, short, port)
            if run["errors"] or not run["per_second"]:
                raise RuntimeError(f"Locust is not reliable: {run['outcomes']}")
            reached.append(run["per_second"])
            save()


class Bench:
    def __init__(self, stand: Stand, machine: Machine, record: Record) -> None:
        self.stand, self.machine, self.record = stand, machine, record

    def ceiling(self, scenario: Scenario) -> float:
        known = self.record.content["client_ceilings"]
        reached: list[float] = known[str(scenario.buyers) if scenario.buyers else "journeys"]
        return statistics.median(reached)

    async def measure(self, scenario: Scenario, users: int = 0) -> dict[str, Any]:
        quiet = self.machine.wait_until_quiet(QUIET_BELOW, QUIET_FOR_S, PATIENCE_S)
        at = datetime.now(UTC).isoformat(timespec="seconds")
        run = await self.stand.run(scenario, self.ceiling(scenario), users)
        evidence = run.pop("evidence")
        rejected = rules.rejections(evidence)
        return {
            "at": at,
            **run,
            "cpu_before": round(quiet, 3),
            "evidence": asdict(evidence),
            "rejected": rejected,
        }

    async def cell(self, scenario: Scenario, round_: int) -> None:
        """One valid run, or none if this cell has used up its repeats."""
        strategy = self.stand.strategy
        users = self.record.content["users"]["chosen"] if not scenario.buyers else 0
        while not self.record.has(scenario.id, strategy, round_):
            if self.record.rejected(scenario.id, strategy) > rules.REPEATS_PER_CELL:
                say(f"  {scenario.id} {strategy}: too many rejected runs, not measured")
                return
            run = {**await self.measure(scenario, users), "round": round_}
            self.record.runs.append(run)
            self.record.save()
            say(summary(run))

    async def try_users(self, scenario: Scenario, users: int) -> dict[str, Any]:
        """The valid run with this many users: the one in the file, or a new one."""
        search = self.record.content["users"]["runs"]
        known = [
            run for run in search
            if (run["strategy"], run["users"]) == (self.stand.strategy, users)
        ]  # fmt: skip
        for run in known:
            if not run["rejected"]:
                return dict(run)
        for _ in range(rules.REPEATS_PER_CELL + 1 - len(known)):
            run = await self.measure(scenario, users)
            search.append(run)
            self.record.save()
            say(summary(run))
            if not run["rejected"]:
                return run
        raise RuntimeError(f"no valid run with {users} users")

    async def find_users(self, strategies: tuple[str, ...]) -> None:
        """The most users with whom every strategy still answers quickly (docs/plan.md, 12.2)."""
        search = self.record.content["users"]
        short = replace(S2, ramp_s=12, measured_s=USERS_TRIAL_S)
        for strategy in (name for name in S2.strategies if name in strategies):
            if strategy in search["most"]:
                continue
            await self.stand.use(strategy, 1)
            best = 0
            for users in USERS_TRIED:
                run = await self.try_users(short, users)
                if users_are_too_many(run):
                    break
                best = users
            search["most"][strategy] = best
            self.record.save()
        search["chosen"] = min(search["most"].values())
        if not search["chosen"]:
            raise RuntimeError("even the smallest number of users is too many")
        self.record.save()
        say(f"S2 runs with {search['chosen']} users; most per strategy: {search['most']}")

    async def everything(self, rounds: int, only: list[str], strategies: tuple[str, ...]) -> None:
        if "S2" in only and not self.record.content["users"]["chosen"]:
            await self.find_users(strategies)
        for round_ in range(rounds):
            for strategy in order_of(round_, strategies):
                shapes = (1, 3) if round_ % 2 == 0 else (3, 1)
                for containers in shapes:
                    todo = [
                        scenario
                        for scenario in (SCENARIOS[id_] for id_ in only)
                        if scenario.containers == containers
                        and strategy in scenario.strategies
                        and not self.record.has(scenario.id, strategy, round_)
                    ]
                    if not todo:
                        continue
                    await self.stand.use(strategy, containers)
                    # Not counted: the first requests after a start open connections and load code.
                    await self.stand.run(replace(S1, containers=containers), self.ceiling(S1))
                    for scenario in todo:
                        await self.cell(scenario, round_)
        self.record.content["finished"] = datetime.now(UTC).isoformat(timespec="seconds")
        self.record.save()


def say(text: str) -> None:
    sys.stdout.write(text + "\n")
    sys.stdout.flush()


def summary(run: dict[str, Any]) -> str:
    said = f"  {run['scenario']} {run['strategy']:<11}"
    if "users" in run:
        said += f"{run['users']:>4} users {run['per_second']:>7.1f} journeys/s, reserve"
    else:
        said += f"{run['seconds']:>8.2f} s {run['per_second']:>7.1f}/s"
    said += f" p95 {run['latency_ms'].get('p95', 0):>8.1f} ms  oversold {run['oversold']:>4}"
    said += f"  violated {run['violated'] or '-'}  others {run['evidence']['others_cpu']}"
    said += f"  client {run['evidence']['client_cpu']:.0%}/{run['evidence']['client_share']:.0%}"
    return said + (f"\n    REJECTED: {'; '.join(run['rejected'])}" if run["rejected"] else "")


@contextmanager
def open_machine() -> Iterator[Machine]:
    machine = Machine()
    try:
        yield machine
    finally:
        machine.close()


async def run(args: argparse.Namespace) -> Path:
    commit = git("rev-parse", "HEAD")
    started = datetime.now(UTC)
    if args.resume:
        record = Record(args.resume, json.loads(args.resume.read_text()))
        content = record.content
        if (content["commit"], content["rules_version"]) != (commit, rules.VERSION):
            raise SystemExit("this file belongs to another commit or other rules; start a new one")
        # The commit alone does not say it: --try accepts changes that are not committed.
        if content["changed_files"] != uncommitted().splitlines():
            raise SystemExit("other files are changed than when this file was begun")
        if content["finished"]:
            raise SystemExit("this file is complete; nothing is left to measure")
        content["continued"].append(started.isoformat(timespec="seconds"))
    else:
        name = f"{'trial' if args.trial else 'bench'}-{started:%Y%m%dT%H%M%SZ}.json"
        record = Record(
            RESULTS / name,
            {
                "format": FORMAT,
                "commit": commit,
                "changed_files": uncommitted().splitlines(),
                "rules_version": rules.VERSION,
                "started": started.isoformat(timespec="seconds"),
                "continued": [],
                "finished": None,
                "rounds": args.rounds,
                "only": args.only,
                "strategies": args.strategies,
                "settings": SETTINGS,
                "machine": describe(),
                "client_ceilings": {},
                "users": {"chosen": None, "most": {}, "runs": []},
                "runs": [],
            },
        )
    content = record.content
    stack = ChaosStack()
    engine = create_engine(DATABASE_URL, pool_size=2)
    with open_machine() as machine:
        stand = Stand(stack, create_sessionmaker(engine, every_merchant=True), machine)
        try:
            await ceilings(machine, content["client_ceilings"], record.save)
            say(f"the client alone, per second: {content['client_ceilings']}")
            first = order_of(0, tuple(content["strategies"]))[0]
            stack.down()  # an empty database, and images built now
            await asyncio.to_thread(stack.up, {**SETTINGS, "INVENTORY_STRATEGY": first})
            migrate()
            stand.expected_images = stand.images()
            content.setdefault("images", []).append(stand.expected_images)
            record.save()
            bench = Bench(stand, machine, record)
            await bench.everything(content["rounds"], content["only"], tuple(content["strategies"]))
        finally:
            await engine.dispose()
            if not args.keep:
                await asyncio.to_thread(stack.down)
    return record.path


def main() -> int:
    parser = argparse.ArgumentParser(description="Measure all strategies in all scenarios.")
    parser.add_argument("--rounds", type=int, default=ROUNDS)
    parser.add_argument("--only", nargs="+", choices=sorted(SCENARIOS), default=sorted(SCENARIOS))
    parser.add_argument("--strategies", nargs="+", choices=ALL, default=list(ALL))
    parser.add_argument("--try", dest="trial", action="store_true", help="not for the report")
    parser.add_argument("--resume", type=Path, help="continue this result file")
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    args = parser.parse_args()
    if not args.trial and (changed := uncommitted()):
        sys.stderr.write(f"Commit first, so that the result names what was measured:\n{changed}\n")
        return 2
    say(BEFORE_YOU_START)
    say(str(asyncio.run(run(args))))
    return 0


if __name__ == "__main__":
    sys.exit(main())
