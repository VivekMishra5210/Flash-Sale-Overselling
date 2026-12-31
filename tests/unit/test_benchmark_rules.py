"""When a run counts: every rule rejects a run made to break it, and nothing else rejects one."""

import argparse
import asyncio
import itertools
import json
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from dataclasses import fields, replace
from pathlib import Path
from typing import Any, cast

import pytest

from app.observability.metrics import clock
from benchmark import rules, run_all
from benchmark.load import stampede
from benchmark.machine import Machine, Sample, Watch, describe, memory, on_wsl
from benchmark.rules import Evidence, rejections
from benchmark.run_all import Bench, Record, order_of
from benchmark.scenarios import (
    ALL,
    ROUNDS,
    S1,
    S2,
    SCENARIOS,
    Stand,
    journeys,
    latency_ms,
    make_evidence,
    percentile,
    sums,
    users_are_too_many,
)

IMAGES = {"api": "sha256:1", "reconciler": "sha256:2"}
GOOD = Evidence(
    on_mains=True, pulse_gap_s=1.0, others_cpu=0.15, on_wsl=True, clock_error=-0.005,
    client_cpu=0.70, client_share=0.50, expected_images=IMAGES, running_images=dict(IMAGES),
)  # fmt: skip


def test_a_run_at_every_limit_still_counts() -> None:
    assert rejections(GOOD) == []


@pytest.mark.parametrize(
    ("broken", "reason"),
    [
        ({"on_mains": False}, "battery"),
        ({"on_mains": None}, "nobody knows"),
        ({"pulse_gap_s": 1.01}, "slept or froze"),
        ({"others_cpu": 0.151}, "other programs"),
        ({"others_cpu": None}, "unknown"),
        ({"clock_error": 0.0051}, "clock was wrong"),
        ({"clock_error": -0.0051}, "clock was wrong"),
        ({"clock_error": None}, "could not be compared"),
        ({"client_cpu": 0.71}, "process of the client"),
        ({"client_share": 0.51}, "client was at"),
        ({"running_images": {**IMAGES, "api": "sha256:3"}}, "images built"),
        ({"running_images": {"api": "sha256:1"}}, "images built"),
        ({"expected_images": {}, "running_images": {}}, "images built"),
    ],
)
def test_every_rule_rejects_what_it_is_for(broken: dict[str, Any], reason: str) -> None:
    found = rejections(replace(GOOD, **broken))
    assert len(found) == 1
    assert reason in found[0]


def test_without_wsl_there_is_no_second_clock() -> None:
    assert rejections(replace(GOOD, on_wsl=False, clock_error=None)) == []


def test_no_rule_can_see_what_the_system_did() -> None:
    """Slow, wrong, full of errors: a rule about that would choose the results it likes."""
    assert {field.name for field in fields(Evidence)} == {
        "on_mains", "pulse_gap_s", "others_cpu", "on_wsl", "clock_error", "client_cpu",
        "client_share", "expected_images", "running_images",
    }  # fmt: skip


def test_the_rules_are_the_approved_ones() -> None:
    """A change needs a new VERSION, and everything measured again."""
    assert (
        rules.VERSION, rules.LONGEST_PULSE_GAP_S, rules.MOST_CPU_FOR_OTHERS, rules.MOST_CLOCK_ERROR,
        rules.MOST_CLIENT_CPU, rules.MOST_OF_CLIENT_CEILING, rules.REPEATS_PER_CELL,
    ) == (2, 1.0, 0.15, 0.005, 0.70, 0.50, 2)  # fmt: skip


# --- the evidence is real ---


@pytest.fixture(scope="module")
def machine() -> Iterator[Machine]:
    machine = Machine()
    yield machine
    machine.close()


def test_memory_is_recorded_for_linux_and_windows(machine: Machine) -> None:
    with Watch(machine) as watch:
        time.sleep(0.2)
    assert watch.usage is not None
    found = memory(watch.usage)
    assert (found["windows"] is not None) == on_wsl()
    for system in found.values():
        assert system is None or 0 < system["least_free"] < system["total"]
    before = Sample(1, 0, 0, windows_memory_mb=(16000, 900))
    after = Sample(2, 0, 0, windows_memory_mb=(16000, 4000))
    assert machine.usage(before, after).windows_memory_mb == (16000, 900)


def test_a_computer_that_sleeps_is_noticed() -> None:
    """A process that is stopped cannot wake up either."""
    code = (
        "import sys, time\n"
        "from benchmark.machine import Machine, Watch\n"
        "machine = Machine()\n"
        "with Watch(machine) as watch:\n"
        "    sys.stdout.write('ready\\n'); sys.stdout.flush(); time.sleep(2.5)\n"
        "sys.stdout.write(str(watch.usage.pulse_gap_s))\n"
        "machine.close()\n"
    )
    process = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True)
    assert process.stdout is not None
    assert process.stdout.readline() == "ready\n"
    os.kill(process.pid, signal.SIGSTOP)
    time.sleep(1.4)
    os.kill(process.pid, signal.SIGCONT)
    gap = float(process.communicate(timeout=20)[0])
    assert gap > 1.0
    assert rejections(replace(GOOD, pulse_gap_s=gap))


def test_other_programs_are_noticed(machine: Machine) -> None:
    before = machine.sample()
    burning = subprocess.Popen([sys.executable, "-c", "while True: pass"])
    try:
        time.sleep(1.5)
        usage = machine.usage(before, machine.sample())
    finally:
        burning.kill()
        burning.wait()
    assert usage.vm_busy_s > 1.0
    # The same second, if the program had been ours:
    ours = make_evidence(usage, usage.vm_busy_s, 0, 0, IMAGES, IMAGES)
    theirs = make_evidence(usage, 0, 0, 0, IMAGES, IMAGES)
    assert ours.others_cpu is not None and theirs.others_cpu is not None
    assert theirs.others_cpu > ours.others_cpu


def test_the_docker_engine_is_not_another_program(tmp_path: Path, monkeypatch: Any) -> None:
    stat = tmp_path / "cpu.stat"
    monkeypatch.setattr("benchmark.machine._DOCKER", (tmp_path / "missing", stat))
    machine = Machine()
    try:
        assert machine.sample().docker_busy_s == 0  # not readable: it counts as another program
        stat.write_text("usage_usec 1500000\nuser_usec 1\n")
        before = machine.sample()
        stat.write_text("usage_usec 4000000\nuser_usec 1\n")
        assert machine.usage(before, machine.sample()).docker_busy_s == 2.5
    finally:
        machine.close()


def test_a_wrong_clock_and_a_pulled_plug_are_noticed(machine: Machine) -> None:
    before = Sample(
        at=100, vm_busy_s=0, docker_busy_s=0, windows_at=500, windows_busy_s=0, on_mains=True
    )
    after = Sample(
        at=109.1, vm_busy_s=0, docker_busy_s=0, windows_at=510, windows_busy_s=0, on_mains=False
    )
    usage = machine.usage(before, after)
    assert usage.clock_error == pytest.approx(-0.09)
    assert usage.on_mains is False
    assert machine.usage(before, replace(after, on_mains=None)).on_mains is None


def test_a_busy_computer_is_waited_for_and_then_given_up(machine: Machine) -> None:
    with pytest.raises(RuntimeError, match="not quiet"):
        machine.wait_until_quiet(most=0.0, seconds=0.1, patience_s=0.2)


def test_the_description_names_nobody() -> None:
    text = json.dumps(describe())
    assert os.uname().nodename not in text
    assert Path.home().name not in text


# --- the runner ---


def a_run(**changes: Any) -> dict[str, Any]:
    return {
        "scenario": "S1", "strategy": "naive", "seconds": 8.0, "per_second": 250.0,
        "latency_ms": {"p95": 1.0}, "oversold": 0, "violated": [], "evidence": GOOD, **changes,
    }  # fmt: skip


class FakeStand:
    """Answers `run` with what it was given."""

    strategy = "naive"

    def __init__(self, *runs: dict[str, Any]) -> None:
        self.runs = list(runs)

    async def use(self, strategy: str, _containers: int) -> None:
        self.strategy = strategy

    async def run(self, *_: Any) -> dict[str, Any]:
        return dict(self.runs.pop(0))


class QuietMachine:
    def wait_until_quiet(self, *_: Any) -> float:
        return 0.01


def bench_with(tmp_path: Path, *runs: dict[str, Any]) -> Bench:
    content = {
        "runs": [], "users": {"chosen": None}, "client_ceilings": {"2000": [9.0, 1000.0, 1200.0]}
    }  # fmt: skip
    stand = cast(Stand, FakeStand(*runs))
    return Bench(stand, cast(Machine, QuietMachine()), Record(tmp_path / "bench-x.json", content))


async def test_a_run_that_oversells_counts_and_is_not_repeated(tmp_path: Path) -> None:
    terrible = a_run(
        oversold=1900, violated=["I1", "I2", "I5"], per_second=0.1, killed_containers=["api"]
    )
    bench = bench_with(tmp_path, terrible, a_run())
    await bench.cell(S1, 0)
    await bench.cell(S1, 0)
    [run] = bench.record.runs
    assert run["rejected"] == []
    assert run["oversold"] == 1900
    assert json.loads(bench.record.path.read_text())["runs"][0]["violated"] == ["I1", "I2", "I5"]


async def test_rejected_runs_are_kept_and_repeated_twice_per_cell(tmp_path: Path) -> None:
    bad = a_run(evidence=replace(GOOD, on_mains=False))
    bench = bench_with(tmp_path, bad, a_run(), bad, bad, a_run())
    await bench.cell(S1, 0)
    assert [bool(run["rejected"]) for run in bench.record.runs] == [True, False]
    await bench.cell(S1, 1)  # two more bad ones: the cell has used up its repeats
    assert [bool(run["rejected"]) for run in bench.record.runs] == [True, False, True, True]
    assert not bench.record.has("S1", "naive", 1)
    await bench.cell(S1, 2)
    assert len(bench.record.runs) == 4  # not even tried


async def test_the_search_for_users_repeats_only_rejected_runs(tmp_path: Path) -> None:
    def tried(p95: float, **changes: Any) -> dict[str, Any]:
        return a_run(latency_ms={"p95": p95}, errors=0.0, users=0, **changes)

    asleep = {"evidence": replace(GOOD, pulse_gap_s=5.0)}
    # atomic: 5 is fine, 10 is fine at the second attempt, 15 too slow. redis_lua: 10 too slow.
    bench = bench_with(
        tmp_path, tried(1), tried(5000, **asleep), tried(2), tried(1000), tried(1), tried(3000)
    )
    bench.record.content.update(
        users={"chosen": None, "most": {}, "runs": []},
        client_ceilings={"journeys": [1.0]},
    )
    await bench.find_users(("atomic", "redis_lua"))
    users = bench.record.content["users"]
    assert users["most"] == {"atomic": 10, "redis_lua": 5}
    assert users["chosen"] == 5
    assert len(users["runs"]) == 6


class Killed(Exception):
    """Stands for a kill: nothing after it happens."""


class StandKilledAfter(FakeStand):
    async def run(self, *_: Any) -> dict[str, Any]:
        if not self.runs:
            raise Killed
        return await super().run()


def continued(bench: Bench, *runs: dict[str, Any]) -> Bench:
    """What a new process has: the file, and nothing else."""
    record = Record(bench.record.path, json.loads(bench.record.path.read_text()))
    return Bench(cast(Stand, StandKilledAfter(*runs)), cast(Machine, QuietMachine()), record)


async def test_after_a_kill_only_the_run_that_was_cut_off_is_made_again(tmp_path: Path) -> None:
    """One run per life of the process, for S1 with two strategies and two rounds."""
    names = ("naive", "atomic")
    bench = bench_with(tmp_path)
    bench.record.save()
    asleep = replace(GOOD, pulse_gap_s=5.0)
    lives: list[tuple[str, dict[str, Any]]] = [
        ("naive", {}),
        ("atomic", {"evidence": asleep}),
        ("atomic", {}),
        ("naive", {"oversold": 7}),
        ("atomic", {}),
    ]
    written: list[dict[str, Any]] = []
    for number, (strategy, changes) in enumerate(lives):
        # The first is the uncounted run after a start.
        runs = a_run(), a_run(strategy=strategy, per_second=float(number), **changes)
        bench = continued(bench, *runs)
        if number < len(lives) - 1:
            with pytest.raises(Killed):
                await bench.everything(2, ["S1"], names)
        else:
            await bench.everything(2, ["S1"], names)
        now = json.loads(bench.record.path.read_text())["runs"]
        assert now[:-1] == written  # nothing that was finished has changed or was repeated
        written = now
    assert [run["per_second"] for run in written] == [0, 1, 2, 3, 4]
    assert [bool(run["rejected"]) for run in written] == [False, True, False, False, False]
    assert bench.record.content["finished"]


_SLOW_BENCH = """
import asyncio, sys
from pathlib import Path
from tests.unit.test_benchmark_rules import FakeStand, a_run, bench_with

class SlowStand(FakeStand):
    async def run(self, *_):
        await asyncio.sleep(0.3)
        return a_run(strategy=self.strategy)

bench = bench_with(Path(sys.argv[1]))
bench.stand = SlowStand()
bench.record.save()
asyncio.run(bench.everything(3, ["S1"], ("naive", "atomic")))
"""


def test_a_process_killed_half_way_leaves_a_file_that_can_be_continued(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A real SIGKILL: no `finally` and no exit handler runs."""
    path = tmp_path / "bench-x.json"
    process = subprocess.Popen([sys.executable, "-c", _SLOW_BENCH, str(tmp_path)])
    try:
        until = time.monotonic() + 30
        while not path.exists() or len(json.loads(path.read_text())["runs"]) < 3:
            assert process.poll() is None and time.monotonic() < until
            time.sleep(0.02)
    finally:
        process.kill()
        process.wait()
    left = json.loads(path.read_text())
    assert "finished" not in left
    assert 3 <= len(left["runs"]) < 6
    missing = 6 - len(left["runs"])

    bench = Bench(
        cast(Stand, FakeStand(*(a_run() for _ in range(20)))),
        cast(Machine, QuietMachine()),
        Record(path, left),
    )
    before = json.loads(path.read_text())["runs"]
    measured: list[Any] = []
    really = bench.measure

    async def measure(*arguments: Any) -> dict[str, Any]:
        measured.append(arguments)
        return {**await really(*arguments), "strategy": bench.stand.strategy}

    monkeypatch.setattr(bench, "measure", measure)
    asyncio.run(bench.everything(3, ["S1"], ("naive", "atomic")))
    after = json.loads(path.read_text())
    assert after["runs"][: len(before)] == before
    assert len(measured) == missing
    cells = {(run["strategy"], run["round"]) for run in after["runs"]}
    assert len(after["runs"]) == len(cells) == 6


async def test_the_search_for_users_continues_after_a_kill(tmp_path: Path) -> None:
    def tried(users: int, p95: float, **changes: Any) -> dict[str, Any]:
        return a_run(strategy="atomic", latency_ms={"p95": p95}, errors=0.0, users=users, **changes)

    bench = bench_with(tmp_path)
    bench.record.content.update(
        users={"chosen": None, "most": {}, "runs": []}, client_ceilings={"journeys": [1.0]}
    )
    bench.record.save()
    asleep = {"evidence": replace(GOOD, pulse_gap_s=5.0)}
    for run in (tried(5, 1), tried(10, 1, **asleep), tried(10, 2)):
        bench = continued(bench, run)
        with pytest.raises(Killed):
            await bench.find_users(("atomic",))
    bench = continued(bench, tried(15, 1000))
    await bench.find_users(("atomic",))
    users = json.loads(bench.record.path.read_text())["users"]
    assert [run["users"] for run in users["runs"]] == [5, 10, 10, 15]
    assert users["chosen"] == 10


async def test_rejected_tries_count_across_a_kill(tmp_path: Path) -> None:
    asleep = a_run(strategy="atomic", users=5, evidence=replace(GOOD, pulse_gap_s=5.0))
    bench = bench_with(tmp_path)
    bench.record.content.update(
        users={"chosen": None, "most": {}, "runs": []}, client_ceilings={"journeys": [1.0]}
    )
    bench.record.save()
    bench = continued(bench, asleep, asleep)
    with pytest.raises(Killed):
        await bench.find_users(("atomic",))
    with pytest.raises(RuntimeError, match="no valid run"):
        await continued(bench, asleep, a_run(strategy="atomic", users=5)).find_users(("atomic",))


def test_every_strategy_has_every_place_in_the_order() -> None:
    orders = [order_of(round_) for round_ in range(3)]
    assert all(sorted(order) == sorted(ALL) for order in orders)
    assert len({order[0] for order in orders}) == 3
    for before, after in itertools.pairwise(orders):
        assert before[-1] != after[0]  # or it would go on without a restart


def test_a_full_measurement_has_54_runs() -> None:
    cells = sum(len(scenario.strategies) for scenario in SCENARIOS.values())
    assert cells * ROUNDS == 54


def test_uncommitted_changes_stop_a_full_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(run_all, "uncommitted", lambda: " M app/main.py")
    monkeypatch.setattr(sys, "argv", ["run_all"])
    assert run_all.main() == 2


async def test_a_file_of_another_commit_is_not_continued(tmp_path: Path) -> None:
    path = tmp_path / "bench-x.json"
    path.write_text(json.dumps({"commit": "0" * 40, "rules_version": rules.VERSION}))
    with pytest.raises(SystemExit, match="another commit"):
        await run_all.run(argparse.Namespace(resume=path, trial=False))


async def test_a_file_begun_with_other_changes_or_complete_is_not_continued(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "bench-x.json"
    known = {"commit": run_all.git("rev-parse", "HEAD"), "rules_version": rules.VERSION}
    path.write_text(json.dumps({**known, "changed_files": [], "finished": "now"}))
    arguments = argparse.Namespace(resume=path, trial=True)
    monkeypatch.setattr(run_all, "uncommitted", lambda: " M app/main.py")
    with pytest.raises(SystemExit, match="other files"):
        await run_all.run(arguments)
    monkeypatch.setattr(run_all, "uncommitted", lambda: "")
    with pytest.raises(SystemExit, match="complete"):
        await run_all.run(arguments)


# --- numbers ---


def test_percentiles_are_real_values() -> None:
    values = [float(i) for i in range(1, 101)]
    assert [percentile(values, p) for p in (0.5, 0.95, 0.99)] == [50, 95, 99]
    assert percentile([7.0], 0.95) == 7
    assert percentile([1.0, 9.0], 0.95) == 9
    assert latency_ms([0.0012, 0.5])["max"] == 500
    assert latency_ms([]) == {}


def test_sums_of_the_metrics() -> None:
    text = (
        'flashguard_lease_seconds_sum{step="acquire"} 1.5\n'
        'flashguard_lease_seconds_sum{step="complete"} 0.5\n'
        'flashguard_http_request_seconds_sum{route="/a"} 2.0\n'
        'flashguard_http_request_seconds_sum{route="/b"} 3.0\n'
        "flashguard_retries_total 4.0\nflashguard_retries_created 1.7e+09\n"
        "python_gc_objects_collected_total 9.0\n"
    )
    assert sums(text) == {
        "acquire_lease_seconds_sum": 1.5, "complete_lease_seconds_sum": 0.5,
        "http_request_seconds_sum": 5.0, "retries_total": 4.0,
    }  # fmt: skip


def test_when_users_are_too_many() -> None:
    good = {"latency_ms": {"p95": 999.9}, "errors": 0.0099}
    assert not users_are_too_many(good)
    assert users_are_too_many({**good, "latency_ms": {"p95": 1000.0}})
    assert users_are_too_many({**good, "errors": 0.01})
    assert users_are_too_many({**good, "latency_ms": {}})


@pytest.fixture
def server() -> Iterator[tuple[int, list[str]]]:
    """A web server that sells: `pay` always works, every tenth reserve is hung up on."""
    asked: list[str] = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                head = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
                length = 0
                if "content-length: " in head:
                    length = int(head.split("content-length: ")[1].split("\r\n")[0])
                await reader.readexactly(length)
                asked.append(head.split(" http")[0])
                reserves = sum("reservations" in line for line in asked)
                if asked[-1].endswith("/sale/reservations") and reserves % 10 == 0:
                    break
                await asyncio.sleep(0.05)
                body = b'{"id":"r","provider_order_id":"o","status":"captured"}'
                writer.write(b"HTTP/1.1 201 Created\r\ncontent-length: %d\r\n\r\n" % len(body))
                writer.write(body)
        except (EOFError, OSError):
            pass
        writer.close()

    loop = asyncio.new_event_loop()
    listening = loop.run_until_complete(asyncio.start_server(serve, "127.0.0.1", 0))
    thread = threading.Thread(target=loop.run_forever)
    thread.start()
    yield listening.sockets[0].getsockname()[1], asked
    loop.call_soon_threadsafe(loop.stop)
    thread.join()


def test_the_stampede_counts_everybody(server: tuple[int, list[str]]) -> None:
    port, asked = server
    sale = cast(uuid.UUID, "sale")
    result = stampede("127.0.0.1", port, sale, buyers=40, processes=2)
    assert dict(result.outcomes) == {"201": 36, "no answer: IncompleteReadError": 4}
    assert len(result.waits) == 40
    assert 0.05 <= max(result.waits) <= result.seconds < 5
    assert asked.count("get /healthz") == 40
    assert asked.index("post /v1/sales/sale/reservations") == 40  # nobody starts early


def test_the_busiest_process_and_the_whole_time_count(monkeypatch: pytest.MonkeyPatch) -> None:
    parts = [([("201", 1.0)], 10.0, 12.0, 0.2), ([("201", 2.0)], 10.5, 15.0, 0.9)]
    monkeypatch.setattr("benchmark.load.in_processes", lambda *_: parts)
    result = stampede("", 0, uuid.uuid4(), buyers=2, processes=2)
    assert (result.client_cpu, result.seconds, result.per_second) == (0.9, 5.0, 0.4)


def test_locust_makes_journeys_and_we_take_the_times(server: tuple[int, list[str]]) -> None:
    port, _ = server
    short = replace(S2, ramp_s=2, measured_s=2)
    began = clock()
    run = journeys(port, cast(uuid.UUID, "sale"), 4, short, mock_port=port)
    assert clock() - began < 20
    done = run["outcomes"]
    # About 4 users x 2 s / 0.15 s, less what the server hung up on.
    assert 20 < done["journey ok"] <= 54
    assert abs(done["reserve ok"] - done["journey ok"]) <= 4 + 4  # one per user at each end
    failed = sum(n for name, n in done.items() if not name.endswith(" ok"))
    assert failed > 0
    requests = sum(n for name, n in done.items() if not name.startswith("journey"))
    assert run["errors"] == pytest.approx(failed / requests, abs=1e-4)
    assert run["latency_ms"]["p50"] >= 50
    assert run["journey_ms"]["p50"] >= 150


def _processes_with(text: str) -> list[int]:
    found = []
    for folder in Path("/proc").glob("[0-9]*"):
        try:
            if text.encode() in (folder / "environ").read_bytes():
                found.append(int(folder.name))
        except OSError:
            continue
    return found


def test_locust_does_not_outlive_a_killed_benchmark(server: tuple[int, list[str]]) -> None:
    port, asked = server
    mark = uuid.uuid4()
    code = (
        "import uuid\n"
        "from dataclasses import replace\n"
        "from benchmark.scenarios import S2, journeys\n"
        f"journeys({port}, uuid.UUID('{mark}'), 2, replace(S2, ramp_s=30), mock_port={port})\n"
    )
    process = subprocess.Popen([sys.executable, "-c", code])
    try:
        until = time.monotonic() + 30
        while not any("reservations" in line for line in asked):
            assert process.poll() is None and time.monotonic() < until
            time.sleep(0.1)
        assert _processes_with(f"BENCH_SALE={mark}")
    finally:
        process.kill()
        process.wait()
    until = time.monotonic() + 10
    while _processes_with(f"BENCH_SALE={mark}"):
        assert time.monotonic() < until, "Locust is still running"
        time.sleep(0.1)


def test_watch_measures_its_own_length(machine: Machine) -> None:
    with Watch(machine) as watch:
        time.sleep(0.3)
    assert watch.usage is not None
    assert 0.25 < watch.usage.seconds < 3
    assert watch.usage.pulse_gap_s < 1
    assert watch.usage.least_free_memory_mb > 0
