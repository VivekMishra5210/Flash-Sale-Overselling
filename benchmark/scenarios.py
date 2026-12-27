"""S1 to S4 (docs/plan.md, 12.2): what one run does and what it reports."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.observability.metrics import clock
from app.schemas.admin import InvariantsResponse
from benchmark.burst import COMPOSE_ADMIN_TOKEN, read_invariants, wait_until_drained
from benchmark.chaos_stack import PORTS, REPOSITORY, ChaosStack
from benchmark.load import stampede
from benchmark.machine import Machine, Usage, Watch, cores, on_wsl
from benchmark.rules import Evidence
from benchmark.sales import insert_sale
from benchmark.scale import until_ready

HOST = "127.0.0.1"
ALL = ("naive", "local_lock", "pessimistic", "atomic", "optimistic", "redis_lua")
CORRECT = ("pessimistic", "atomic", "optimistic", "redis_lua")
ROUNDS = 3
CLIENT_PROCESSES = 4
FURTHER_APIS = ("api_b", "api_c")
# The settings a new checkout has, written down so that nobody's shell or .env can change them.
SETTINGS = {
    "ENVIRONMENT": "dev",
    "DB_POOL_SIZE": "20",
    "NAIVE_RACE_DELAY_MS": "0",
    "REDIS_APPENDFSYNC": "always",
    "WAITING_ROOMS": "off",
    "MOCK_LATENCY_MS": "0",
}
# They never pause, so few of them already keep one API process busy.
USERS_TRIED = (5, 10, 15, 25, 50, 100, 200, 400, 800)
USERS_TRIAL_S = 30.0
MOST_P95_S = 1.0  # for a reserve in S2, with less than this share of errors
MOST_ERRORS = 0.01
# Run inside a container with `docker exec` because the port is not published.
_READ_METRICS = (
    "import urllib.request as u;print(u.urlopen('http://127.0.0.1:9100/metrics').read().decode())"
)
_SUMS = ("http_request_seconds", "lease_seconds", "lock_wait_seconds", "db_pool_busy_seconds",
         "version_conflicts", "retries")  # fmt: skip


@dataclass(frozen=True, slots=True)
class Scenario:
    id: str
    title: str
    strategies: tuple[str, ...]
    units: int
    containers: int
    buyers: int = 0  # all at once; 0 = a journey with Locust
    ramp_s: float = 60
    measured_s: float = 120


S1 = Scenario("S1", "2,000 buyers at once, 100 units", ALL, 100, 1, 2000)
S2 = Scenario("S2", "Reserve, check out, pay, for two minutes",
              ("pessimistic", "atomic", "redis_lua"), 20_000, 1)  # fmt: skip
S3 = Scenario("S3", "2,000 buyers at once, 100 units, three API containers behind nginx",
              ("local_lock", *CORRECT), 100, 3, 2000)  # fmt: skip
S4 = Scenario("S4", "5,000 buyers at once, 10 units", CORRECT, 10, 1, 5000)
SCENARIOS = {scenario.id: scenario for scenario in (S1, S2, S3, S4)}


def percentile(values: Sequence[float], share: float) -> float:
    """The smallest value that at least `share` of all values do not exceed."""
    ordered = sorted(values)
    return ordered[max(0, -int(-share * len(ordered) // 1) - 1)]


def latency_ms(values: Sequence[float]) -> dict[str, float]:
    if not values:
        return {}
    found = {f"p{int(p * 100)}": percentile(values, p) for p in (0.5, 0.95, 0.99)}
    return {name: round(s * 1000, 1) for name, s in {**found, "max": max(values)}.items()}


def sums(text: str) -> dict[str, float]:
    """The totals of the metrics that explain a result, added up over all labels but `step`."""
    found: dict[str, float] = {}
    for line in text.splitlines():
        name, _, value = line.rpartition(" ")
        bare = name.split("{")[0].removeprefix("flashguard_")
        for known in _SUMS:
            if bare in (f"{known}_sum", f"{known}_count", f"{known}_total"):
                step = name.split('step="')[1].split('"')[0] + "_" if 'step="' in name else ""
                key = step + bare
                found[key] = found.get(key, 0) + float(value)
    return found


class Stand:
    """The stack of its own that the benchmark runs against, in a chosen shape."""

    def __init__(
        self, stack: ChaosStack, sessions: async_sessionmaker[AsyncSession], machine: Machine
    ) -> None:
        self.stack, self.sessions, self.machine = stack, sessions, machine
        self.strategy, self.containers = "", 3
        self.expected_images: dict[str, str] = {}

    async def use(self, strategy: str, containers: int) -> None:
        """New containers for a new strategy, so that every start is the same."""
        if strategy != self.strategy:
            settings = {**SETTINGS, "INVENTORY_STRATEGY": strategy}
            await asyncio.to_thread(self.stack.up, settings, build=False)
            self.strategy, self.containers = strategy, 3
        if containers != self.containers:
            change = self.stack.start if containers == 3 else self.stack.stop
            await asyncio.gather(*(asyncio.to_thread(change, name) for name in FURTHER_APIS))
            self.containers = containers
        for port in ("API_PORT", "API_B_PORT", "API_C_PORT")[:containers]:
            await until_ready(f"http://{HOST}:{PORTS[port]}")
        await asyncio.sleep(3)  # nginx looks for containers every 2 s

    def apis(self) -> list[str]:
        return ["api", *FURTHER_APIS][: self.containers]

    def state(self) -> dict[str, dict[str, Any]]:
        """Of the running containers, by service."""
        return {
            item["Config"]["Labels"]["com.docker.compose.service"]: item
            for item in self.stack.containers()
            if item["State"]["Running"]
        }

    def images(self) -> dict[str, str]:
        """What our own code runs in. The others are fixed by their tags in docker-compose.yml."""
        return {
            name: item["Image"]
            for name, item in sorted(self.state().items())
            if name not in ("postgres", "redis", "nginx") and name not in FURTHER_APIS
        }

    def cpu_seconds(self) -> dict[str, float]:
        names = list(self.state())
        with ThreadPoolExecutor(len(names)) as pool:
            parts = pool.map(lambda name: self.stack.cpu_seconds([name]), names)
        return {name: used for part in parts for name, used in part.items()}

    def server_sums(self) -> dict[str, float]:
        total: dict[str, float] = {}
        for name in self.apis():
            for key, value in sums(self.stack.run_in(name, "python", "-c", _READ_METRICS)).items():
                total[key] = total.get(key, 0) + value
        return total

    async def new_sale(self, admin: httpx.AsyncClient, units: int) -> uuid.UUID:
        sale_id = await insert_sale(self.sessions, units=units, hold_ttl_s=600)
        (await admin.post(f"/admin/sales/{sale_id}/reset")).raise_for_status()
        return sale_id

    async def run(self, scenario: Scenario, ceiling: float, users: int = 0) -> dict[str, Any]:
        """One run, with its evidence. Nothing here decides whether it counts."""
        url = f"http://{HOST}:{PORTS['API_PORT']}"
        port = PORTS["NGINX_PORT" if scenario.containers > 1 else "API_PORT"]
        async with httpx.AsyncClient(
            base_url=url, headers={"X-Admin-Token": COMPOSE_ADMIN_TOKEN}, timeout=60,
            trust_env=False,
        ) as admin:  # fmt: skip
            sale_id = await self.new_sale(admin, scenario.units)
            sums_before = await asyncio.to_thread(self.server_sums)
            cpu_before = await asyncio.to_thread(self.cpu_seconds)
            with Watch(self.machine) as watch:
                if scenario.buyers:
                    found = await asyncio.to_thread(_burst, port, sale_id, scenario.buyers, ceiling)
                else:
                    found = await asyncio.to_thread(journeys, port, sale_id, users, scenario)
                    found["client_share"] = found["per_second"] / ceiling
            cpu_after = await asyncio.to_thread(self.cpu_seconds)
            sums_after = await asyncio.to_thread(self.server_sums)
            if not scenario.buyers:
                await payments_arrived()
            report, drained_s = await wait_until_drained(admin, sale_id)
            if not scenario.buyers:
                report = await settled(admin, sale_id, report)
        assert watch.usage is not None
        used = {name: cpu_after[name] - cpu_before.get(name, 0) for name in cpu_after}
        client = found.pop("client_cpu_seconds")
        killed = [
            name for name, item in self.state().items()
            if item["State"]["OOMKilled"] or item["RestartCount"]
        ]  # fmt: skip
        snapshot = report.snapshot
        ours = sum(used.values()) + client + watch.usage.docker_busy_s
        evidence = make_evidence(
            watch.usage, ours, found.pop("client_cpu"),
            found.pop("client_share"), self.expected_images, await asyncio.to_thread(self.images),
        )  # fmt: skip
        return {
            "scenario": scenario.id,
            "strategy": self.strategy,
            **found,
            "given_away": snapshot.held + snapshot.sold
            if report.redis is None
            else report.redis.held + report.redis.sold,
            "promised": snapshot.reservations,
            "oversold": snapshot.oversold_units,
            "violated": [check.id for check in report.checks if check.status == "fail"],
            "postgres_complete_after_s": round(drained_s, 2),
            "server": {
                key: round(value - sums_before.get(key, 0), 4) for key, value in sums_after.items()
            },
            "cores": {name: round(s / watch.usage.seconds, 2) for name, s in used.items()},
            # Who else was busy, in cores. Docker: the engine itself, which passes on the requests.
            "other_cores": {
                "windows": None
                if watch.usage.windows_busy_s is None
                else round(watch.usage.windows_busy_s / watch.usage.seconds, 2),
                "docker": round(watch.usage.docker_busy_s / watch.usage.seconds, 2),
                "linux": round((watch.usage.vm_busy_s - ours) / watch.usage.seconds, 2),
            },
            "least_free_memory_mb": watch.usage.least_free_memory_mb,
            "killed_containers": killed,
            "evidence": evidence,
        }


def make_evidence(
    usage: Usage,
    ours_s: float,
    client_cpu: float,
    client_share: float,
    expected: dict[str, str],
    running: dict[str, str],
) -> Evidence:
    others = None
    if usage.windows_busy_s is not None or usage.clock_error is None:
        busy = max(0.0, usage.vm_busy_s - ours_s) + (usage.windows_busy_s or 0)
        others = round(busy / usage.seconds / cores(), 4)
    return Evidence(
        on_mains=usage.on_mains,
        pulse_gap_s=round(usage.pulse_gap_s, 3),
        others_cpu=others,
        on_wsl=on_wsl(),
        clock_error=None if usage.clock_error is None else round(usage.clock_error, 6),
        client_cpu=round(client_cpu, 3),
        client_share=round(client_share, 3),
        expected_images=expected,
        running_images=running,
    )


def _burst(port: int, sale_id: uuid.UUID, buyers: int, ceiling: float) -> dict[str, Any]:
    result = stampede(HOST, port, sale_id, buyers, CLIENT_PROCESSES)
    return {
        "seconds": round(result.seconds, 3),
        "per_second": round(result.per_second, 1),
        "latency_ms": latency_ms(result.waits),
        "outcomes": dict(sorted(result.outcomes.items())),
        "client_cpu": result.client_cpu,
        "client_cpu_seconds": result.client_cpu * result.seconds * CLIENT_PROCESSES,
        "client_share": result.per_second / ceiling,
    }


def journeys(
    port: int, sale_id: uuid.UUID, users: int, scenario: Scenario, mock_port: int | None = None
) -> dict[str, Any]:
    """Locust against `port`. Counts what ends in the measured time, after everybody arrived."""
    processes = min(CLIENT_PROCESSES, users)
    with tempfile.TemporaryDirectory(prefix="flashguard-bench-") as folder:
        # Locust needs about 2 s to start. Its slow clock would bring the last users too late, so
        # it is told to be done 10 s before the measuring begins, or in half of a short ramp.
        began = clock() + 3
        until = began + scenario.ramp_s + scenario.measured_s
        arrive_s = max(scenario.ramp_s - 10, scenario.ramp_s / 2)
        env = os.environ | {
            "BENCH_SALE": str(sale_id),
            "BENCH_MOCK": f"http://{HOST}:{mock_port or PORTS['MOCK_PAYMENT_PORT']}",
            "BENCH_FOLDER": folder,
            "BENCH_PARENT": str(os.getpid()),
            "BENCH_FROM": str(began + scenario.ramp_s),
            "BENCH_UNTIL": str(until),
            "PYTHONWARNINGS": "ignore",
        }
        with (
            socket.socket() as probe
        ):  # its processes talk to each other; the default may be in use
            probe.bind((HOST, 0))
            own_port = str(probe.getsockname()[1])
        with (Path(folder) / "log").open("wb") as log:
            locust = subprocess.Popen(
                [sys.executable, "-m", "locust", "-f", str(REPOSITORY / "benchmark/locustfile.py"),
                 "--headless", "--host", f"http://{HOST}:{port}", "--users", str(users),
                 "--spawn-rate", str(max(1, users / arrive_s)), "--processes", str(processes),
                 "--master-bind-port", own_port, "--master-port", own_port, "--only-summary"],
                cwd=REPOSITORY, env=env, stdout=log, stderr=subprocess.STDOUT,
            )  # fmt: skip
            try:
                records: list[Path] = []
                while len(records) < processes:
                    time.sleep(0.1)
                    records = list(Path(folder).glob("*.json"))
                    if locust.poll() is not None or clock() > until + 60:
                        raise RuntimeError(
                            f"Locust failed:\n{(Path(folder) / 'log').read_text()[-3000:]}"
                        )
            finally:
                locust.terminate()
                locust.wait(30)
        found = [json.loads(path.read_text()) for path in records]
    seen = [tuple(entry) for record in found for entry in record["seen"]]
    outcomes: dict[str, int] = {}
    for step, _, answer in seen:
        outcomes[f"{step} {answer}"] = outcomes.get(f"{step} {answer}", 0) + 1
    requests = [answer for step, _, answer in seen if step != "journey"]
    done = [seconds for step, seconds, _ in seen if step == "journey"]
    cpu = [record["client_cpu"] for record in found]
    return {
        "users": users,
        "seconds": scenario.measured_s,
        "per_second": round(len(done) / scenario.measured_s, 1),
        "latency_ms": latency_ms([s for step, s, _ in seen if step == "reserve"]),
        "journey_ms": latency_ms(done),
        "errors": round(sum(a != "ok" for a in requests) / max(1, len(requests)), 5),
        "outcomes": dict(sorted(outcomes.items())),
        "client_cpu": max(cpu),
        "client_cpu_seconds": sum(cpu) * (scenario.ramp_s + scenario.measured_s),
    }


async def payments_arrived() -> None:
    async with httpx.AsyncClient(trust_env=False, timeout=30) as http:
        url = f"http://{HOST}:{PORTS['MOCK_PAYMENT_PORT']}/stats"
        for _ in range(300):
            if not (await http.get(url)).json()["pending_webhooks"]:
                return
            await asyncio.sleep(0.2)


async def settled(
    admin: httpx.AsyncClient, sale_id: uuid.UUID, report: InvariantsResponse
) -> InvariantsResponse:
    """The last webhooks are applied within moments. One that never is stays a violation."""
    for _ in range(50):
        if report.ok:
            break
        await asyncio.sleep(0.2)
        report = await read_invariants(admin, sale_id)
    return report


def users_are_too_many(run: dict[str, Any]) -> bool:
    slow = not run["latency_ms"] or run["latency_ms"]["p95"] >= MOST_P95_S * 1000
    return slow or run["errors"] >= MOST_ERRORS
