"""One API container against three, behind nginx.

    uv run python -m benchmark.scale local-lock  # does an in-process lock survive this?
    uv run python -m benchmark.scale compare     # atomic and redis_lua, on 1 and 3 containers

Each run is a burst of 2,000 buyers at the same moment on a new sale, against the stack of
benchmark/chaos.py (never the dev stack). A number only counts if the load generator was not the
limit, so before that it is measured itself: against an nginx that always gives the same answer.

Results go to benchmark/results/scale-<what>-<time>.json, every single run included.
"""

import argparse
import asyncio
import json
import statistics
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.db.session import create_engine, create_sessionmaker
from app.schemas.admin import InvariantsResponse
from benchmark.burst import wait_until_drained
from benchmark.chaos import ADMIN, APIS, BASE, DATABASE_URL, NGINX, migrate
from benchmark.chaos_stack import REPOSITORY, ChaosStack
from benchmark.load import Burst, burst
from benchmark.sales import insert_sale

BUYERS = 2000
FURTHER = ("api_b", "api_c")
# Not one that Docker picks: those are in the range of the client's own ports, and one that
# thousands of closed connections still occupy cannot be opened.
CEILING_PORT = 18090
SERVICES = ("nginx", "postgres", "redis")
# Run inside a container with `docker exec` because the port is not published.
READ_METRICS = (
    "import urllib.request as u;print(u.urlopen('http://127.0.0.1:9100/metrics').read().decode())"
)
CONSTANT_ANSWER = """
worker_processes 4;
worker_rlimit_nofile 40000;
events { worker_connections 16384; }
http { access_log off; keepalive_requests 1000000; server { listen 8080 backlog=4096; location / {
  default_type application/problem+json; return ANSWER; } } }
"""


@dataclass
class Run:
    strategy: str
    containers: int
    units: int
    through: str  # "nginx" or "directly"
    client_processes: int
    seconds: float
    per_second: float
    created: int
    oversold: int
    invariants_ok: bool
    outcomes: dict[str, int]
    client_cpu: float  # the busiest process, share of one core
    cores: dict[str, float]  # used on average during the burst
    postgres_connections: int  # the most at any time


class Stand:
    def __init__(self, stack: ChaosStack, engine: AsyncEngine, sessions: Any) -> None:
        self.stack = stack
        self.engine = engine
        self.sessions: async_sessionmaker[AsyncSession] = sessions
        self.running = 3
        self.strategy: tuple[str, dict[str, str]] = ("", {})

    async def use(self, strategy: str, containers: int, **settings: str) -> None:
        if (strategy, settings) != self.strategy:
            await asyncio.to_thread(
                self.stack.up, {**BASE, "INVENTORY_STRATEGY": strategy, **settings}
            )
            self.strategy, self.running = (strategy, settings), 3
            await asyncio.sleep(3)  # nginx looks for the new containers every 2 s
        if containers != self.running:
            change = self.stack.start if containers == 3 else self.stack.stop
            for service in FURTHER:
                await asyncio.to_thread(change, service)
            for url in APIS[1:] if containers == 3 else []:
                await until_ready(url)
            self.running = containers
            await asyncio.sleep(3)
        if containers == 3:
            await until_nginx_uses_all(self.stack)

    async def measure(self, units: int, processes: int, through: str = "nginx") -> Run:
        strategy, _ = self.strategy
        sale_id = await insert_sale(self.sessions, units=units)
        apis = ["api", *FURTHER][: self.running]
        services = [*apis, *SERVICES]
        async with httpx.AsyncClient(
            base_url=APIS[0], headers=ADMIN, timeout=60, trust_env=False
        ) as admin:
            (await admin.post(f"/admin/sales/{sale_id}/reset")).raise_for_status()
            done = asyncio.Event()
            watch = asyncio.create_task(self._connections(done))
            cpu = await asyncio.to_thread(self.stack.cpu_seconds, services)
            url = NGINX if through == "nginx" else APIS[0]
            result: Burst = await asyncio.to_thread(burst, url, sale_id, BUYERS, processes)
            cpu_after = await asyncio.to_thread(self.stack.cpu_seconds, services)
            done.set()
            report: InvariantsResponse
            report, _ = await wait_until_drained(admin, sale_id)
        outcomes = Counter(answer.outcome for answer in result.answers)
        run = Run(
            strategy=strategy,
            containers=self.running,
            units=units,
            through=through,
            client_processes=processes,
            seconds=round(result.seconds, 2),
            per_second=round(result.per_second, 1),
            created=outcomes["201"],
            oversold=report.snapshot.oversold_units,
            invariants_ok=report.ok,
            outcomes=dict(outcomes),
            client_cpu=max(result.client_cpu),
            cores={n: round((cpu_after[n] - cpu[n]) / result.seconds, 2) for n in services},
            postgres_connections=await watch,
        )
        sys.stdout.write(
            f"{run.strategy:<11}{run.containers} container(s) {run.through:<9}{units:>5} units"
            f"{run.seconds:>7.2f} s{run.per_second:>7.0f}/s  created {run.created:>4}"
            f"  oversold {run.oversold:>3}  client {run.client_cpu:.0%}"
            f"  connections {run.postgres_connections:>2}  cores {run.cores}\n"
        )
        sys.stdout.flush()
        return run

    async def _connections(self, done: asyncio.Event) -> int:
        most = 0
        query = text(
            "SELECT count(*) FROM pg_stat_activity"
            " WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()"
        )
        async with self.engine.connect() as connection:
            while not done.is_set():
                most = max(most, int((await connection.scalar(query)) or 0))
                await connection.rollback()
                await asyncio.sleep(0.05)
        return most


async def until_ready(url: str) -> None:
    async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
        for _ in range(100):
            try:
                if (await client.get(f"{url}/readyz")).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            await asyncio.sleep(0.2)
    raise RuntimeError(f"{url} does not start")


async def until_nginx_uses_all(stack: ChaosStack) -> None:
    """Three containers that are ready are not yet three that nginx sends requests to: after a
    failed lookup it goes on with old addresses. Without this check such a run would count."""

    def answered(name: str) -> float:
        text = stack.run_in(name, "python", "-c", READ_METRICS)
        return sum(
            float(line.rpartition(" ")[2])
            for line in text.splitlines()
            if line.startswith("flashguard_http_request_seconds_count")
        )

    names = ("api", *FURTHER)
    for _ in range(30):
        before = [await asyncio.to_thread(answered, name) for name in names]
        async with httpx.AsyncClient(trust_env=False, timeout=5) as client:
            answers = await asyncio.gather(
                *(client.get(f"{NGINX}/healthz") for _ in range(60)), return_exceptions=True
            )
        after = [await asyncio.to_thread(answered, name) for name in names]
        good = all(isinstance(one, httpx.Response) and one.is_success for one in answers)
        # An even share is 20. More than a few, because Docker's health checks count as well.
        if good and all(new - old >= 10 for old, new in zip(before, after, strict=True)):
            return
        await asyncio.sleep(1)
    raise RuntimeError("nginx does not send requests to all three containers")


@contextmanager
def constant_answer(answer: str = '409 \'{"code":"SOLD_OUT"}\'') -> Iterator[str]:
    """An nginx that does nothing. What the client reaches here is all it can ever reach."""
    name = f"flashguard-ceiling-{uuid.uuid4().hex[:8]}"

    def docker(*arguments: str) -> str:
        done = subprocess.run(["docker", *arguments], capture_output=True, text=True, check=True)
        return done.stdout.strip()

    # One that a killed benchmark has left behind would still hold the port.
    if left := docker("ps", "-aq", "--filter", "name=^flashguard-ceiling-[0-9a-f]{8}$").split():
        docker("rm", "-f", *left)
    config = CONSTANT_ANSWER.replace("ANSWER", answer)
    script = f"cat > /etc/nginx/nginx.conf <<'END'\n{config}END\nexec nginx -g 'daemon off;'"
    docker("run", "-d", "--name", name, "-p", f"127.0.0.1:{CEILING_PORT}:8080", "nginx:1.30-alpine",
           "sh", "-c", script)  # fmt: skip
    try:
        url = f"http://127.0.0.1:{CEILING_PORT}"
        for _ in range(100):
            try:
                httpx.get(url, trust_env=False)
                break
            except httpx.HTTPError:
                time.sleep(0.1)
        else:
            raise RuntimeError("the server with the constant answer does not start")
        yield url
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False)


async def ceiling(processes: int) -> list[float]:
    with constant_answer() as url:
        await asyncio.sleep(1)
        found = []
        for _ in range(3):
            result = await asyncio.to_thread(burst, url, uuid.uuid4(), BUYERS, processes)
            if any(answer.outcome != "409 SOLD_OUT" for answer in result.answers):
                raise RuntimeError("the constant answer did not arrive")
            found.append(round(result.per_second, 1))
    sys.stdout.write(f"client alone, {processes} processes: {found} per second\n")
    return found


async def local_lock(stand: Stand, args: argparse.Namespace) -> dict[str, Any]:
    await stand.use("local_lock", 3)
    return {"runs": [asdict(await stand.measure(100, args.processes)) for _ in range(args.runs)]}


async def compare(stand: Stand, args: argparse.Namespace) -> dict[str, Any]:
    limits = {n: await ceiling(n) for n in (args.processes, args.processes * 2)}
    runs: list[Run] = []
    for number in range(args.runs):
        # In turn, so that whatever changes over time does not favour one of them.
        for strategy in ("atomic", "redis_lua")[:: -1 if number % 2 else 1]:
            for containers in (3, 1)[:: -1 if number % 2 else 1]:
                await stand.use(strategy, containers)
                await stand.measure(100, args.processes)  # warm-up, not counted
                for units in (100, 2000):
                    runs.append(await stand.measure(units, args.processes))
                    if containers == 1:
                        runs.append(await stand.measure(units, args.processes, "directly"))
                    else:
                        # Twice the client processes: if this is faster, the client was the limit.
                        runs.append(await stand.measure(units, args.processes * 2))
    kinds: dict[tuple[Any, ...], list[Run]] = {}
    for run in runs:
        key = (run.strategy, run.containers, run.units, run.through, run.client_processes)
        kinds.setdefault(key, []).append(run)
    summary = []
    for (strategy, containers, units, through, processes), same in sorted(kinds.items()):
        rate = statistics.median(run.per_second for run in same)
        summary.append(
            {
                "strategy": strategy,
                "containers": containers,
                "units": units,
                "through": through,
                "client_processes": processes,
                "per_second_median": rate,
                "per_second_all": [run.per_second for run in same],
                "of_client_ceiling": round(rate / statistics.median(limits[processes]), 2),
                "busiest_client_process": max(run.client_cpu for run in same),
                "correct": all(run.invariants_ok for run in same),
            }
        )
        sys.stdout.write(json.dumps(summary[-1]) + "\n")
    return {
        "client_ceiling": limits,
        "summary": summary,
        "most_postgres_connections": max(run.postgres_connections for run in runs),
        "runs": [asdict(run) for run in runs],
    }


async def main_async(args: argparse.Namespace) -> dict[str, Any]:
    stack = ChaosStack()
    engine = create_engine(DATABASE_URL, pool_size=2)
    stand = Stand(stack, engine, create_sessionmaker(engine, every_merchant=True))
    try:
        first = "local_lock" if args.what == "local-lock" else "atomic"
        await asyncio.to_thread(stack.up, {**BASE, "INVENTORY_STRATEGY": first})
        migrate()
        return await (local_lock if args.what == "local-lock" else compare)(stand, args)
    finally:
        await engine.dispose()
        if not args.keep:
            await asyncio.to_thread(stack.down)


def main() -> int:
    parser = argparse.ArgumentParser(description="One API container against three.")
    parser.add_argument("what", choices=["local-lock", "compare"])
    parser.add_argument("--runs", type=int, help="default: 10 for local-lock, 3 for compare")
    parser.add_argument("--processes", type=int, default=4, help="of the load generator")
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    args = parser.parse_args()
    args.runs = args.runs or (10 if args.what == "local-lock" else 3)
    result = asyncio.run(main_async(args))
    started = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder = REPOSITORY / "benchmark" / "results"
    folder.mkdir(exist_ok=True)
    path = folder / f"scale-{args.what}-{started}.json"
    path.write_text(json.dumps(result, indent=1) + "\n")
    sys.stdout.write(f"{path}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
