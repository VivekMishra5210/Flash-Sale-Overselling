"""Many buyers in one waiting room: how many polls that makes, and how long everything takes.

    uv run python -m benchmark.waiting_room [--buyers 10000] [--rate 50] [--seconds 75]

Every buyer has a connection of their own, joins before the start, polls exactly when told to, and
reserves once admitted. The stack is the one of benchmark/chaos.py: three API containers behind
nginx, never the dev stack.

Results go to benchmark/results/waiting-room-<time>.json.
"""

import argparse
import asyncio
import json
import random
import statistics
import sys
import time
import uuid
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx
from sqlalchemy import text

from app.db.session import create_engine, create_sessionmaker
from app.services.waiting_room import ADMISSION_VALID
from benchmark.burst import raise_open_file_limit
from benchmark.chaos import ADMIN, APIS, BASE, DATABASE_URL, NGINX, migrate
from benchmark.chaos_stack import PORTS, REPOSITORY, ChaosStack
from benchmark.load import Connection, in_processes
from benchmark.sales import insert_sale

API_CONTAINERS = ("api", "api_b", "api_c")
OTHERS = ("nginx", "redis", "postgres", "admitter")
# Everybody has joined this long before the start. Polls are up to 30 s apart, so it takes a while
# until they are spread as they would be in a long wait.
EARLY_S = 80
QUIET = (-50, -20)  # seconds before the start in which only polls happen


@dataclass
class Seen:
    """What the buyers of one process saw. Times are seconds after the start of the sale."""

    polls: list[tuple[float, float]] = field(default_factory=list)  # (sent, answered after)
    joins: list[float] = field(default_factory=list)  # answered after
    reserves: list[float] = field(default_factory=list)
    waited_for_token: list[float] = field(default_factory=list)  # from admission to knowing it
    admitted: list[float] = field(default_factory=list)  # when
    answers: Counter[str] = field(default_factory=Counter)
    cpu: float = 0.0


def share_of_buyers(
    sale_id: uuid.UUID, first: int, buyers: int, start_at: float, join_s: float, seconds: float
) -> Seen:
    raise_open_file_limit(buyers + 256)
    seen = Seen()
    stop_at = start_at + seconds

    async def ask(
        connection: Connection, name: str, method: str, path: str, me: str, **more: Any
    ) -> tuple[int, Any]:
        headers = {"X-Customer-Id": me, **more.get("headers", {})}
        try:
            status, body = await connection.request(method, path, headers, more.get("body"))
        except (OSError, EOFError, asyncio.LimitOverrunError) as exc:
            seen.answers[f"{name}: no answer ({type(exc).__name__})"] += 1
            return 0, None
        code = body.get("code") or body.get("status")
        seen.answers[f"{name}: {status} {code}"] += 1
        return status, body

    async def buyer(number: int) -> None:
        rng = random.Random(number)
        me = f"buyer-{number}"
        connection = Connection("127.0.0.1", PORTS["NGINX_PORT"])
        queue = f"/v1/sales/{sale_id}/queue"
        await asyncio.sleep(max(0, start_at - time.time() - rng.uniform(5, 5 + join_s)))
        try:
            while time.time() < stop_at:
                began = time.monotonic()
                status, ticket = await ask(connection, "join", "POST", queue, me)
                if status == 201:
                    seen.joins.append(time.monotonic() - began)
                    break
                await asyncio.sleep(1)
            else:
                return
            while ticket["status"] == "WAITING":
                pause = ticket["poll_after_ms"] / 1000
                if time.time() + pause > stop_at:
                    return
                await asyncio.sleep(pause)
                sent, began = time.time(), time.monotonic()
                path = f"{queue}/{ticket['ticket_id']}"
                status, answer = await ask(connection, "poll", "GET", path, me)
                if status == 200:
                    seen.polls.append((sent - start_at, time.monotonic() - began))
                    ticket = answer
            if ticket["status"] != "ADMITTED":
                return
            until = datetime.fromisoformat(ticket["admission_expires_at"]).timestamp()
            admitted = until - ADMISSION_VALID.total_seconds()
            seen.admitted.append(admitted - start_at)
            seen.waited_for_token.append(time.time() - admitted)
            began = time.monotonic()
            await ask(
                connection, "reserve", "POST", f"/v1/sales/{sale_id}/reservations", me, body={},
                headers={"Idempotency-Key": me, "X-Admission-Token": ticket["admission_token"]},
            )  # fmt: skip
            seen.reserves.append(time.monotonic() - began)
        finally:
            connection.close()

    async def run() -> None:
        await asyncio.gather(*(buyer(number) for number in range(first, first + buyers)))

    cpu, began = time.process_time(), time.monotonic()
    asyncio.run(run())
    seen.cpu = (time.process_time() - cpu) / (time.monotonic() - began)
    return seen


def quantiles(values: Sequence[float]) -> dict[str, float]:
    if len(values) < 2:
        return {"count": len(values)}
    cuts = statistics.quantiles(values, n=100, method="inclusive")
    found = {"p50": cuts[49], "p95": cuts[94], "p99": cuts[98], "max": max(values)}
    return {"count": len(values)} | {name: round(value, 4) for name, value in found.items()}


async def nginx_requests() -> int:
    """What the server has counted. Third line: accepted, handled, requests."""
    async with httpx.AsyncClient(trust_env=False) as client:
        lines = (await client.get(f"{NGINX}/nginx-status")).text.splitlines()
    return int(lines[2].split()[2])


async def run(args: argparse.Namespace) -> dict[str, Any]:
    stack = ChaosStack()
    engine = create_engine(DATABASE_URL, pool_size=2)
    try:
        await asyncio.to_thread(stack.up, {**BASE, "INVENTORY_STRATEGY": args.strategy})
        migrate()
        await asyncio.sleep(3)

        async def transactions() -> int:
            async with engine.connect() as connection:
                query = "SELECT xact_commit + xact_rollback FROM pg_stat_database WHERE datname = "
                return int((await connection.scalar(text(f"{query}current_database()"))) or 0)

        async def rates(seconds: float) -> tuple[float, float, dict[str, float]]:
            """Per second: transactions in Postgres, requests at nginx; and cores used."""
            services = [*API_CONTAINERS, *OTHERS]
            before = await transactions(), await nginx_requests()
            cpu = await asyncio.to_thread(stack.cpu_seconds, services)
            began = time.monotonic()
            await asyncio.sleep(seconds)
            cpu_after = await asyncio.to_thread(stack.cpu_seconds, services)
            after = await transactions(), await nginx_requests()
            took = time.monotonic() - began
            cores = {name: round((cpu_after[name] - cpu[name]) / took, 2) for name in services}
            return (after[0] - before[0]) / took, (after[1] - before[1]) / took, cores

        until_start = args.join_s + EARLY_S + 20
        idle, _, _ = await rates(10)
        sessions = create_sessionmaker(engine, every_merchant=True)
        sale_id = await insert_sale(
            sessions, units=args.buyers * 2, admit_rate=args.rate, starts_in_s=until_start
        )
        start_at = time.time() + until_start
        async with httpx.AsyncClient(trust_env=False, timeout=30) as client:
            reset = await client.post(f"{APIS[0]}/admin/sales/{sale_id}/reset", headers=ADMIN)
            reset.raise_for_status()
        counted = await nginx_requests()
        share = args.buyers // args.processes
        buyers = asyncio.create_task(
            asyncio.to_thread(
                in_processes,
                share_of_buyers,
                [
                    (
                        sale_id,
                        i * share,
                        share,
                        start_at - EARLY_S,
                        args.join_s,
                        args.seconds + EARLY_S,
                    )
                    for i in range(args.processes)
                ],
            )
        )
        # Everybody has joined, nobody is admitted yet: only polls.
        await asyncio.sleep(start_at + QUIET[0] - time.time())
        waiting_tx, waiting_requests, waiting_cores = await rates(QUIET[1] - QUIET[0])
        await asyncio.sleep(start_at + 5 - time.time())
        selling_tx, selling_requests, selling_cores = await rates(args.seconds - 15)
        seen = await buyers
        counted = await nginx_requests() - counted
        async with httpx.AsyncClient(trust_env=False, timeout=30) as client:
            url = f"{APIS[0]}/admin/sales/{sale_id}/invariants"
            ok = (await client.get(url, headers=ADMIN)).json()["ok"]
    finally:
        await engine.dispose()
        if not args.keep:
            await asyncio.to_thread(stack.down)

    # The buyers count from before the start, so that the quiet phase is measured too.
    polls = [(sent - EARLY_S, took) for one in seen for sent, took in one.polls]
    per_second = Counter(int(sent) for sent, _ in polls)
    selling = [per_second[second] for second in range(5, args.seconds - 5)]
    admitted = sorted(moment - EARLY_S for one in seen for moment in one.admitted)
    in_time = [m for m in admitted if 1 <= m < args.seconds - 31]
    return {
        "buyers": share * args.processes,
        "admit_rate": args.rate,
        "strategy": args.strategy,
        "polls": {
            "before the start, per second": round(
                statistics.mean(per_second[second] for second in range(*QUIET)), 1
            ),
            "during the sale, per second": round(statistics.mean(selling), 1),
            "busiest second": max(per_second.values()),
        },
        "poll_s": quantiles([took for _, took in polls]),
        "join_s": quantiles([took for one in seen for took in one.joins]),
        "reserve_s": quantiles([took for one in seen for took in one.reserves]),
        "admitted_per_second": round(len(in_time) / (args.seconds - 32), 1),
        "knows_after_s": quantiles([wait for one in seen for wait in one.waited_for_token]),
        "nginx_requests_per_second": {
            "only polls": round(waiting_requests, 1),
            "during the sale": round(selling_requests, 1),
        },
        "postgres_transactions_per_second": {
            "nobody there": round(idle, 1),
            "only polls": round(waiting_tx, 1),
            "during the sale": round(selling_tx, 1),
        },
        "cores": {"only polls": waiting_cores, "during the sale": selling_cores},
        "requests_counted_by_nginx": counted,
        "requests_counted_by_buyers": sum(sum(one.answers.values()) for one in seen),
        "answers": dict(sorted(sum((one.answers for one in seen), Counter()).items())),
        "client_cpu": [round(one.cpu, 2) for one in seen],
        "invariants_ok": ok,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Many buyers in one waiting room.")
    parser.add_argument("--buyers", type=int, default=10_000)
    parser.add_argument("--rate", type=int, default=50, help="admitted per second")
    parser.add_argument("--seconds", type=int, default=75, help="of the sale")
    parser.add_argument("--join-s", type=float, default=15, help="time in which all join")
    parser.add_argument("--processes", type=int, default=4)
    parser.add_argument("--strategy", default="redis_lua", choices=["redis_lua", "atomic"])
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    args = parser.parse_args()
    result = asyncio.run(run(args))
    started = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder = REPOSITORY / "benchmark" / "results"
    folder.mkdir(exist_ok=True)
    body = json.dumps(result, indent=1)
    (folder / f"waiting-room-{started}.json").write_text(body + "\n")
    sys.stdout.write(body + "\n")
    return 0 if result["invariants_ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
