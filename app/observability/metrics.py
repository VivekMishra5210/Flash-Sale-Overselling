"""All metrics of the API and the workers. Each process serves its own on `METRICS_PORT`, a separate
port that nginx does not know and Compose does not publish.

No label may grow with use: every new value is a new time series that Prometheus keeps. So never a
customer, reservation, order, merchant or raw URL. The one exception is `sale_id` on the stock of at
most 20 recent sales. tests/unit/test_metrics.py holds the list of allowed labels.
"""

import time
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

import prometheus_client
from prometheus_client import Counter, Gauge, Histogram
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric
from prometheus_client.registry import Collector
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.errors import AppError
from app.db.models import DriftAction, DriftKind

if TYPE_CHECKING:  # it uses the strategies, and they use this module
    from app.services.overview import Overview

METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"})
RESERVE_RESULTS = frozenset(
    {
        "HELD",
        "REPLAYED",
        "SOLD_OUT",
        "CUSTOMER_LIMIT_REACHED",
        "RESERVATION_CONFLICT",
        "SALE_NOT_LIVE",
        "SALE_NOT_FOUND",
        "STOCK_UNAVAILABLE",
        "ADMISSION_REQUIRED",
        "REQUEST_IN_PROGRESS",
        "IDEMPOTENCY_KEY_REUSED",
        "ERROR",
    }
)
_FROM_1_MS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 35)

REQUEST_SECONDS = Histogram(
    "flashguard_http_request_seconds",
    "Time to answer a request",
    ["method", "route", "status"],
    buckets=_FROM_1_MS,
)
RESERVATIONS = Counter(
    "flashguard_reservations", "Answers to reserve requests, by result", ["result"]
)
PAYMENTS = Counter(
    "flashguard_payment_events", "Webhooks and answers of the provider, by result", ["result"]
)
POOL_TIMEOUTS = Counter(
    "flashguard_db_pool_timeouts", "Requests that got no Postgres connection in time"
)
LOCK_WAIT_SECONDS = Histogram(
    "flashguard_lock_wait_seconds",
    "pessimistic: time until the inventory row was locked",
    buckets=_FROM_1_MS,
)
VERSION_CONFLICTS = Counter(
    "flashguard_version_conflicts", "optimistic: attempts lost to another buyer"
)
RETRIES = Counter("flashguard_retries", "optimistic: attempts made after a lost one")
LEASE_SECONDS = Histogram(
    "flashguard_lease_seconds",
    "redis_lua: time in the two Postgres transactions of the idempotency lease",
    ["step"],
    buckets=_FROM_1_MS,
)
DRIFT = Counter(
    "flashguard_inventory_drift",
    "Differences between the stores that were found",
    ["kind", "action"],
)
# A series that first appears with the value 1 is no increase for Prometheus, so an alert would miss
# the first drift ever found. These exist from the start, with 0.
for _kind in DriftKind:
    for _action in DriftAction:
        DRIFT.labels(_kind, _action)
for _result in RESERVE_RESULTS:
    RESERVATIONS.labels(_result)
LOOP_SUCCESS = Gauge(
    "flashguard_worker_last_success_timestamp_seconds",
    "When a loop of a worker last finished a round without an error",
    ["loop"],
)
LOOP_INTERVAL = Gauge(
    "flashguard_worker_interval_seconds", "Pause between two rounds of a loop", ["loop"]
)
LOOP_SECONDS = Histogram(
    "flashguard_worker_round_seconds", "Length of a round", ["loop"], buckets=_FROM_1_MS
)
LOOP_FAILURES = Counter("flashguard_worker_failures", "Rounds that ended with an error", ["loop"])

# The normal clocks of Python can be slowed down to correct the time of day; in WSL by up to 10%
# (docs/phases/phase-9.md). This one is not.
_CLOCK = getattr(time, "CLOCK_MONOTONIC_RAW", time.CLOCK_MONOTONIC)


def clock() -> float:
    """Seconds, for measuring durations."""
    return time.clock_gettime(_CLOCK)


@contextmanager
def timed(histogram: Histogram) -> Iterator[None]:
    began = clock()
    try:
        yield
    finally:
        histogram.observe(clock() - began)


def observe_request(scope: Any, status: int, seconds: float) -> None:
    """`scope`: after routing, so it says which route it was. An unknown URL has none; its text
    would let any scanner create series."""
    route = getattr(scope.get("route"), "path", "unmatched")
    method = scope["method"] if scope["method"] in METHODS else "OTHER"
    REQUEST_SECONDS.labels(method, route, f"{status // 100}xx").observe(seconds)


@contextmanager
def count_reserve() -> Iterator[None]:
    """Counts what goes wrong inside; the caller counts success."""
    try:
        yield
    except AppError as error:
        RESERVATIONS.labels(error.code if error.code in RESERVE_RESULTS else "ERROR").inc()
        raise
    except Exception:
        RESERVATIONS.labels("ERROR").inc()
        raise


class PoolUse(Collector):
    """Seconds that connections of a pool were in use, added up: the growth per second divided by
    the size is how full the pool was. A plain "in use now" would miss a burst between two looks."""

    def __init__(self, engine: AsyncEngine, size: int) -> None:
        self._size = size
        self._in_use = 0
        self._seconds = 0.0
        self._since = clock()
        pool = engine.sync_engine.pool
        event.listen(pool, "checkout", lambda *_: self._change(+1))
        event.listen(pool, "checkin", lambda *_: self._change(-1))

    def _change(self, by: int) -> None:
        now = clock()
        self._seconds += self._in_use * (now - self._since)
        self._since = now
        self._in_use += by

    def collect(self) -> Iterable[Metric]:
        seconds = self._seconds + self._in_use * (clock() - self._since)
        yield CounterMetricFamily(
            "flashguard_db_pool_busy_seconds", "Connections in use x seconds", value=seconds
        )
        yield GaugeMetricFamily(
            "flashguard_db_pool_size", "Most connections this process may use", value=self._size
        )


class SystemState(Collector):
    """What is true for the whole system and not for one process. Only the reconciler reports it:
    three API containers would report it three times. With several reconcilers, use max()."""

    def __init__(self) -> None:
        # Replaced as a whole, so a reader never sees half of it.
        self.latest: Overview | None = None

    def collect(self) -> Iterable[Metric]:
        state = self.latest
        if state is None:
            return
        for name, text, value in (
            (
                "overdue_hold_seconds",
                "Age of the oldest expired hold not returned",
                state.overdue_s,
            ),
            ("stream_waiting_events", "Events Postgres does not have yet", state.stream_events),
            ("stream_lag_seconds", "Age of the oldest of them", state.stream_lag_s),
            ("outbox_waiting", "Outbox events not published yet", state.outbox_events),
            ("outbox_lag_seconds", "Age of the oldest of them", state.outbox_lag_s),
            ("queue_waiting", "Buyers in all waiting rooms", state.buyers_waiting),
            ("oversold_units", "Units promised beyond the stock, recent sales", state.oversold),
            ("orders_need_review", "Orders a person must look at", state.orders_to_review),
            ("refunds_last_day", "Payments marked for refund in 24 h", state.refunds_last_day),
        ):
            yield GaugeMetricFamily(f"flashguard_{name}", text, value=value)
        units = GaugeMetricFamily(
            "flashguard_sale_units", "Stock of recent sales", labels=["sale_id", "state"]
        )
        for sale in state.sales:
            units.add_metric([str(sale.id), "available"], sale.available)
            units.add_metric([str(sale.id), "held"], sale.held)
            units.add_metric([str(sale.id), "sold"], sale.sold)
        yield units


@contextmanager
def serving(port: int, *collectors: Collector) -> Iterator[None]:
    """Serve this process's metrics while inside. Port 0: do not (tests).

    The server has a thread of its own, so it still answers while the event loop is stuck, which is
    when one wants to look. It does none of the system's work."""
    if not port:
        yield
        return
    for collector in collectors:
        prometheus_client.REGISTRY.register(collector)
    server, thread = prometheus_client.start_http_server(port)
    try:
        yield
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
        for collector in collectors:
            prometheus_client.REGISTRY.unregister(collector)
