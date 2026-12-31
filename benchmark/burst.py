"""Burst: reset the sale, fire N reserve requests at once (one customer each), report the outcome.

    uv run python -m benchmark.burst [--requests 2000] [--duplicates 1] [--url ...]
                                   [--sale-id ...] [--expect-strategy NAME]
                                   [--units N] [--strict]

--duplicates N sends every request N times at once with the same Idempotency-Key, like clients that
retry too eagerly. All copies must get the same answer.

Every number is counted from responses or read from the database afterwards. The server's strategy,
pool size and race delay come from the server itself, not from this process's environment.

Exits 0 if the result is what the strategy should produce (`naive` oversells, the others do not)
and no request got two different answers, else 1. 2: the burst could not start.

--strict is for CI. No strategy is excused, and a server that refuses everybody does not pass.
Exits 0 if all is well, 3 if an invariant is violated, 1 for every other finding. So a step can
demand that `naive` fails, and fails for the right reason.
"""

import argparse
import asyncio
import resource
import sys
import uuid
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass

import httpx
from sqlalchemy.exc import SQLAlchemyError

from app.config import get_settings
from app.db.session import create_engine, create_sessionmaker
from app.observability.metrics import clock
from app.schemas.admin import InvariantsResponse
from app.services.idempotency import REPLAYED_HEADER
from benchmark.sales import insert_sale
from scripts.seed import DEMO_SALE_ID

# The default in docker-compose.yml, used when ADMIN_TOKEN is not set on this side.
COMPOSE_ADMIN_TOKEN = "dev-admin-token"
EXPECTED_TO_OVERSELL = frozenset({"naive"})
# httpx's connection pool scans its connections on every request, so one pool of 2,000 makes the
# client the bottleneck. Several smaller clients avoid that.
CONNECTIONS_PER_CLIENT = 100
TIMEOUT_S = 120.0
DRAIN_TIMEOUT_S = 60.0


def raise_open_file_limit(needed: int) -> None:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < needed:
        target = needed if hard == resource.RLIM_INFINITY else min(needed, hard)
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


@dataclass(frozen=True, slots=True)
class Answer:
    outcome: str  # "201", "409 <code>", "<status> <code>" or "no response: <error>"
    reservation_id: str | None = None
    replayed: bool = False

    @property
    def is_final(self) -> bool:
        """Final answers are stored; after any other, a copy of the request may do better."""
        return self.outcome in {"201", "409 SOLD_OUT", "409 CUSTOMER_LIMIT_REACHED"}


def mixed_answers(answers: Sequence[Sequence[Answer]]) -> int:
    """How many requests got different final answers for their copies."""
    return sum(
        len({(copy.outcome, copy.reservation_id) for copy in copies if copy.is_final}) > 1
        for copies in answers
    )


async def reserve(
    client: httpx.AsyncClient, sale_id: uuid.UUID, buyer: str, start: asyncio.Event
) -> Answer:
    await start.wait()
    try:
        response = await client.post(
            f"/v1/sales/{sale_id}/reservations",
            json={"quantity": 1},
            headers={"X-Customer-Id": f"burst-{buyer}", "Idempotency-Key": buyer},
        )
    except httpx.HTTPError as exc:
        return Answer(f"no response: {type(exc).__name__}")
    replayed = REPLAYED_HEADER in response.headers
    if response.status_code == 201:
        return Answer("201", response.json()["id"], replayed)
    try:
        code = response.json()["code"]
    except (ValueError, KeyError, TypeError):
        code = "(no problem code)"
    return Answer(f"{response.status_code} {code}", None, replayed)


async def fire(
    url: str, sale_id: uuid.UUID, requests: int, duplicates: int
) -> tuple[list[list[Answer]], float]:
    """Return the answers to all copies of each request, and the time until the last one."""
    total = requests * duplicates
    clients = [
        httpx.AsyncClient(
            base_url=url,
            timeout=TIMEOUT_S,
            limits=httpx.Limits(max_connections=None),
            trust_env=False,
        )
        for _ in range((total + CONNECTIONS_PER_CLIENT - 1) // CONNECTIONS_PER_CLIENT)
    ]
    buyers = [str(uuid.uuid4()) for _ in range(requests)]
    start = asyncio.Event()
    try:
        tasks = [
            asyncio.create_task(
                reserve(clients[i // CONNECTIONS_PER_CLIENT], sale_id, buyers[i % requests], start)
            )
            for i in range(total)
        ]
        await asyncio.sleep(0)  # let every task reach the start line
        began = clock()
        start.set()
        answers = await asyncio.gather(*tasks)
        elapsed_s = clock() - began
        return [answers[i::requests] for i in range(requests)], elapsed_s
    finally:
        await asyncio.gather(*(client.aclose() for client in clients))


def strict_findings(
    strategy: str, answers: Sequence[Sequence[Answer]], units: int, given_away: int
) -> list[str]:
    """What is wrong although no invariant is violated."""
    found = []
    # `optimistic` may give up under contention and say so; it then sells fewer.
    gives_up = strategy == "optimistic"
    allowed = {"409 RESERVATION_CONFLICT"} if gives_up else set()
    unanswered = Counter(
        copies[0].outcome
        for copies in answers
        if not any(copy.is_final or copy.outcome in allowed for copy in copies)
    )
    if unanswered:
        found.append(f"requests without a final answer: {dict(unanswered)}")
    conflicts = any(copy.outcome in allowed for copies in answers for copy in copies)
    wanted = min(units, len(answers))
    if given_away > wanted or (given_away < wanted and not conflicts):
        found.append(f"{given_away} units were given away, not {wanted}")
    if mixed := mixed_answers(answers):
        found.append(f"{mixed} requests got two different answers")
    return found


def increase(before: int | None, after: int | None) -> str:
    """Growth of a server-side counter during the burst."""
    if before is None or after is None:
        return "n/a (this strategy never retries)"
    return str(after - before)


def format_report(
    answers: Sequence[Sequence[Answer]],
    elapsed_s: float,
    before: InvariantsResponse,
    after: InvariantsResponse,
) -> str:
    snapshot, runtime = after.snapshot, after.runtime
    every = [copy for copies in answers for copy in copies]
    outcomes = Counter(answer.outcome for answer in every)
    created = outcomes["201"]
    named = len({answer.reservation_id for answer in every if answer.reservation_id})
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
        row("different requests", len(answers)),
        row("requests sent", f"{len(every)} (each {len(every) // len(answers)}x)"),
        row("201 Created", created),
        *(row(key, count) for key, count in conflicts.items()),
        row("other errors", sum(others.values())),
        *(row(f"  {key}", count) for key, count in others.items()),
        row("replayed answers", sum(answer.replayed for answer in every)),
        row("requests with mixed answers", mixed_answers(answers)),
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
    if named != snapshot.reservations:
        lines += [
            "",
            f"  NOTE: the 201 answers name {named} reservations but {snapshot.reservations} exist.",
        ]
    return "\n".join(lines)


async def read_invariants(admin: httpx.AsyncClient, sale_id: uuid.UUID) -> InvariantsResponse:
    response = await admin.get(f"/admin/sales/{sale_id}/invariants")
    response.raise_for_status()
    return InvariantsResponse.model_validate(response.json())


async def wait_until_drained(
    admin: httpx.AsyncClient, sale_id: uuid.UUID
) -> tuple[InvariantsResponse, float]:
    """With `redis_lua`, Postgres follows a little later. Wait for it, then check; return how long
    that took. Gives up after a while: the check then fails and shows what is missing."""
    began = clock()
    while True:
        report = await read_invariants(admin, sale_id)
        waited_s = clock() - began
        if report.redis is None or report.redis.waiting_events == 0 or waited_s > DRAIN_TIMEOUT_S:
            return report, waited_s
        await asyncio.sleep(0.05)


async def new_sale(units: int) -> uuid.UUID:
    engine = create_engine(get_settings().database_url, pool_size=1)
    try:
        return await insert_sale(create_sessionmaker(engine, every_merchant=True), units=units)
    finally:
        await engine.dispose()


async def run(args: argparse.Namespace) -> int:
    if args.units is not None:
        try:
            args.sale_id = await new_sale(args.units)
        except (OSError, SQLAlchemyError) as exc:
            sys.stderr.write(f"could not create a sale: {exc}\nRun `make up migrate` first.\n")
            return 2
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
        answers, elapsed_s = await fire(args.url, args.sale_id, args.requests, args.duplicates)
        after, waited_s = await wait_until_drained(admin, args.sale_id)
    sys.stdout.write(format_report(answers, elapsed_s, before, after) + "\n\n")
    if after.redis is not None:
        sys.stdout.write(f"Postgres had everything {waited_s:.2f} s after the last response\n\n")

    if args.strict:
        if not after.ok:
            sys.stdout.write("VERDICT: INVARIANT VIOLATED\n")
            return 3
        findings = strict_findings(
            after.runtime.strategy, answers, after.snapshot.total_units, after.snapshot.reservations
        )
        sys.stdout.write(f"VERDICT: {'; '.join(findings) or 'correct'}\n")
        return 1 if findings else 0
    if mixed := mixed_answers(answers):
        sys.stdout.write(f"VERDICT: IDEMPOTENCY VIOLATED for {mixed} requests\n")
        return 1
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
    parser.add_argument("--duplicates", type=int, default=1, help="copies of each request")
    parser.add_argument("--expect-strategy", help="stop if the API runs a different strategy")
    parser.add_argument("--units", type=int, help="use a new sale with so many units")
    parser.add_argument("--strict", action="store_true", help="for CI, see above")
    args = parser.parse_args()
    raise_open_file_limit(args.requests * args.duplicates + 256)
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
