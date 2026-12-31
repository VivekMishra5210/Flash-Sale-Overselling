"""The metrics of one process. That labels cannot grow is checked with real requests in
tests/integration/test_metrics.py."""

import asyncio
import subprocess
import time
import urllib.request
from pathlib import Path
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY, CollectorRegistry, generate_latest
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import Settings
from app.core.logging import RequestContextMiddleware
from app.observability import metrics
from app.observability.metrics import SystemState, clock, observe_request, serving
from tests.integration.test_health import DEAD_POSTGRES_URL

REPOSITORY = Path(__file__).parent.parent.parent


def test_durations_do_not_use_a_clock_that_may_be_slowed_down() -> None:
    before = time.clock_gettime(time.CLOCK_MONOTONIC_RAW)
    assert before <= clock() <= time.clock_gettime(time.CLOCK_MONOTONIC_RAW)


def test_what_a_client_makes_up_creates_no_series() -> None:
    def series() -> set[tuple[str, ...]]:
        found = metrics.REQUEST_SECONDS.collect()
        return {tuple(s.labels.values()) for metric in found for s in metric.samples}

    observe_request({"method": "GET"}, 404, 0.1)
    observe_request({"method": "MADE-UP-0"}, 404, 0.1)
    known = series()
    for i in range(1, 50):
        observe_request({"method": f"MADE-UP-{i}", "path": f"/{i}"}, 404, 0.1)
    assert series() == known


def test_the_system_reports_nothing_before_it_has_looked() -> None:
    """Zeros would say "all is well"."""
    registry = CollectorRegistry()
    registry.register(SystemState())
    assert b"flashguard_oversold_units" not in generate_latest(registry)


def test_metrics_are_served_only_on_a_port_of_their_own_and_only_meanwhile() -> None:
    def read(port: int) -> str:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as answer:
            return str(answer.read().decode())

    port = 19100
    for _ in range(2):  # the collectors are gone afterwards, so a second start works
        with serving(port, SystemState()):
            assert "flashguard_reservations_total" in read(port)
        with pytest.raises(OSError):
            read(port)
    with serving(0):
        pass
    assert Settings(_env_file=None).metrics_port == 0


async def test_a_frozen_event_loop_can_still_be_looked_at() -> None:
    with serving(19101):
        # Blocks the loop until curl has its answer; served from the loop, this would never end.
        done = subprocess.run(  # noqa: ASYNC221 (blocking is the point)
            ["curl", "-s", "-m", "5", "http://127.0.0.1:19101/metrics"],
            capture_output=True,
            check=True,
        )
    assert b"flashguard_" in done.stdout


def test_compose_does_not_publish_the_port_and_nginx_does_not_know_it() -> None:
    assert ":9100" not in (REPOSITORY / "docker-compose.yml").read_text()
    assert "9100" not in (REPOSITORY / "infra" / "nginx" / "nginx.conf").read_text()


async def test_an_unused_pool_was_never_busy() -> None:
    engine = create_async_engine(DEAD_POSTGRES_URL)
    use = metrics.PoolUse(engine, 7)
    await asyncio.sleep(0.01)
    values = [sample.value for metric in use.collect() for sample in metric.samples]
    assert values == [0, 7]
    await engine.dispose()


async def test_a_request_that_got_no_connection_is_counted() -> None:
    async def app(scope: Any, receive: Any, send: Any) -> None:
        raise PoolTimeout("QueuePool limit reached")

    def counted() -> float:
        return REGISTRY.get_sample_value("flashguard_db_pool_timeouts_total") or 0

    before = counted()
    transport = ASGITransport(app=RequestContextMiddleware(app))
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.get("/")).status_code == 500
    assert counted() == before + 1
