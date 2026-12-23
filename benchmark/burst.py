"""Burst: reset the sale, fire N reserve requests at once (one customer each), report the outcome.

    uv run python -m benchmark.burst [--requests 2000] [--url ...] [--sale-id ...]
                                   [--expect-strategy NAME]

Every number is counted from responses or read from the database afterwards. The server's strategy,
pool size and race delay come from the server itself, not from this process's environment.

Exits 0 if the result is what the strategy should produce (`naive` oversells, the others do not),
else 1.
"""

import argparse
import asyncio
import resource
import sys
import time
import uuid
from collections import Counter

import httpx

from app.config import get_settings
from app.schemas.admin import InvariantsResponse
from scripts.seed import DEMO_SALE_ID

# The default in docker-compose.yml, used when ADMIN_TOKEN is not set on this side.
COMPOSE_ADMIN_TOKEN = "dev-admin-token"
EXPECTED_TO_OVERSELL = frozenset({"naive"})
# httpx's connection pool scans its connections on every request, so one pool of 2,000 makes the
# client the bottleneck. Several smaller clients avoid that.
CONNECTIONS_PER_CLIENT = 100
TIMEOUT_S = 120.0


def raise_open_file_limit(needed: int) -> None:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < needed:
        target = needed if hard == resource.RLIM_INFINITY else min(needed, hard)
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


async def reserve(client: httpx.AsyncClient, sale_id: uuid.UUID, start: asyncio.Event) -> str:
    """Return the outcome: "201", "409 <code>", "<status> <code>" or "no response: <error>"."""
    await start.wait()
    try:
        response = await client.post(
            f"/v1/sales/{sale_id}/reservations",
            json={"quantity": 1},
            headers={
                "X-Customer-Id": f"burst-{uuid.uuid4()}",
                "Idempotency-Key": str(uuid.uuid4()),
            },
        )
    except httpx.HTTPError as exc:
        return f"no response: {type(exc).__name__}"
    if response.status_code == 201:
        return "201"
    try:
        code = response.json()["code"]
    except (ValueError, KeyError, TypeError):
        code = "(no problem code)"
    return f"{response.status_code} {code}"


async def fire(url: str, sale_id: uuid.UUID, requests: int) -> tuple[Counter[str], float]:
    clients = [
        httpx.AsyncClient(
            base_url=url,
            timeout=TIMEOUT_S,
            limits=httpx.Limits(max_connections=None),
            trust_env=False,
        )
        for _ in range((requests + CONNECTIONS_PER_CLIENT - 1) // CONNECTIONS_PER_CLIENT)
    ]
    start = asyncio.Event()
    try:
        tasks = [
            asyncio.create_task(reserve(clients[i // CONNECTIONS_PER_CLIENT], sale_id, start))
            for i in range(requests)
        ]
        await asyncio.sleep(0)  # let every task reach the start line
        began = time.perf_counter()
        start.set()
        outcomes = await asyncio.gather(*tasks)
        return Counter(outcomes), time.perf_counter() - began
    finally:
        await asyncio.gather(*(client.aclose() for client in clients))


def increase(before: int | None, after: int | None) -> str:
    """Growth of a server-side counter during the burst."""
    if before is None or after is None:
        return "n/a (this strategy never retries)"
    return str(after - before)


def format_report(
    requests: int,
    outcomes: Counter[str],
    elapsed_s: float,
    before: InvariantsResponse,
    after: InvariantsResponse,
) -> str:
    snapshot, runtime = after.snapshot, after.runtime
    created = outcomes["201"]
    # RESERVATION_CONFLICT is always listed: 0 is a result too.
    conflicts = {"409 RESERVATION_CONFLICT": 0} | {
        k: n for k, n in sorted(outcomes.items()) if k.startswith("409 ")
    }
    others = {k: n for k, n in sorted(outcomes.items()) if k != "201" and k not in conflicts}
    delay = runtime.naive_race_delay_ms
    delay_text = f"ON ({delay} ms)" if delay else "off"
    if runtime.strategy != "naive":
        delay_text += " (not used by this strategy)"

    def row(label: str, value: object) -> str:
        return f"  {label:<28}{value}"

    lines = [
        "Burst result",
        row("strategy", runtime.strategy),
        row("DB_POOL_SIZE", f"{runtime.db_pool_size} (max concurrent transactions per container)"),
        row("NAIVE_RACE_DELAY_MS", delay_text),
        "",
        row("units", snapshot.total_units),
        row("requests sent", requests),
        row("201 Created", created),
        *(row(key, count) for key, count in conflicts.items()),
        row("other errors", sum(others.values())),
        *(row(f"  {key}", count) for key, count in others.items()),
        row("version conflicts", increase(before.runtime.conflicts, runtime.conflicts)),
        row("retries", increase(before.runtime.retries, runtime.retries)),
        row("time for all responses", f"{elapsed_s:.2f} s (measured by the client)"),
        "",
        row("reservations created", f"{snapshot.reservations} (rows in Postgres)"),
        row("oversold", f"{snapshot.oversold_units} units"),
        row(
            "inventory row",
            f"available {snapshot.available}, held {snapshot.held}, sold {snapshot.sold}",
        ),
        "",
        "Invariants",
        *(f"  {c.id}  {c.status.upper():<12} {c.name}: {c.detail}" for c in after.checks),
    ]
    if created != snapshot.reservations:
        lines += [
            "",
            f"  NOTE: {created} clients got a 201 but {snapshot.reservations} reservations exist.",
        ]
    return "\n".join(lines)


async def read_invariants(admin: httpx.AsyncClient, sale_id: uuid.UUID) -> InvariantsResponse:
    response = await admin.get(f"/admin/sales/{sale_id}/invariants")
    response.raise_for_status()
    return InvariantsResponse.model_validate(response.json())


async def run(args: argparse.Namespace) -> int:
    token = get_settings().admin_token
    admin_token = token.get_secret_value() if token else COMPOSE_ADMIN_TOKEN
    admin = httpx.AsyncClient(
        base_url=args.url,
        headers={"X-Admin-Token": admin_token},
        timeout=TIMEOUT_S,
        trust_env=False,
    )
    async with admin:
        try:
            (await admin.post(f"/admin/sales/{args.sale_id}/reset")).raise_for_status()
        except httpx.HTTPError as exc:
            sys.stderr.write(
                f"could not reset the sale: {exc}\nRun `make up migrate seed` first.\n"
            )
            return 2
        before = await read_invariants(admin, args.sale_id)
        if args.expect_strategy not in (None, before.runtime.strategy):
            sys.stderr.write(
                f"the API runs {before.runtime.strategy!r}, not {args.expect_strategy!r}\n"
            )
            return 2
        outcomes, elapsed_s = await fire(args.url, args.sale_id, args.requests)
        after = await read_invariants(admin, args.sale_id)
    sys.stdout.write(format_report(args.requests, outcomes, elapsed_s, before, after) + "\n\n")

    oversold = after.snapshot.oversold_units > 0
    if after.runtime.strategy in EXPECTED_TO_OVERSELL:
        verdict = "oversold, as expected" if oversold else "did NOT oversell in this run"
        sys.stdout.write(f"VERDICT: {after.runtime.strategy} {verdict}\n")
        return 0 if oversold else 1
    sys.stdout.write("VERDICT: correct\n" if after.ok else "VERDICT: INVARIANT VIOLATED\n")
    return 0 if after.ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Fire simultaneous reserve requests.")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--sale-id", type=uuid.UUID, default=DEMO_SALE_ID)
    parser.add_argument("--requests", type=int, default=2000)
    parser.add_argument("--expect-strategy", help="stop if the API runs a different strategy")
    args = parser.parse_args()
    raise_open_file_limit(args.requests + 256)
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
