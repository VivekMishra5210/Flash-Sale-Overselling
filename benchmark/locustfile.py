"""S2: each user reserves, checks out and pays, again and again, without a pause and as a new
customer every time. Started by benchmark/scenarios.py, which sets the environment.

Locust starts and stops the users. The times are taken here, because Locust uses a clock that can
run too slowly (benchmark/machine.py). Each process writes what it saw to a file of its own.
"""

import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

import gevent  # type: ignore[import-untyped]
from locust import FastHttpUser, events, task
from locust.exception import StopUser
from locust.runners import MasterRunner

from app.observability.metrics import clock

SALE = os.environ["BENCH_SALE"]
MOCK = os.environ["BENCH_MOCK"]
FOLDER = Path(os.environ["BENCH_FOLDER"])
PARENT = int(os.environ["BENCH_PARENT"])
# Only what ends between these two moments counts. The clock is the same in all processes.
FROM, UNTIL = float(os.environ["BENCH_FROM"]), float(os.environ["BENCH_UNTIL"])

seen: list[tuple[str, float, str]] = []  # (step, seconds, answer)
cpu: dict[str, float] = {}


class Buyer(FastHttpUser):
    @task
    def journey(self) -> None:
        if clock() >= UNTIL:
            raise StopUser
        began = clock()
        me = uuid.uuid4().hex
        hold = self._step("reserve", f"/v1/sales/{SALE}/reservations", me, {"quantity": 1})
        if hold is None:
            return
        order = self._step("checkout", f"/v1/reservations/{hold['id']}/checkout", me)
        if order is None:
            return
        paid = self._step("pay", f"{MOCK}/orders/{order['provider_order_id']}/pay", me)
        if paid is not None and paid["status"] == "captured":
            self._note("journey", began, "ok")

    def _step(self, name: str, url: str, me: str, body: Any = None) -> Any:
        began = clock()
        headers = {"X-Customer-Id": me, "Idempotency-Key": f"{name}-{me}"}
        with self.client.post(url, json=body, headers=headers, catch_response=True) as answer:
            good = answer.status_code in (200, 201)
            said = answer.status_code or type(answer.error).__name__  # 0 = no answer
            self._note(name, began, "ok" if good else str(said))
            answer.success()  # what counts as an error is decided from our own record
            return answer.json() if good else None

    @staticmethod
    def _note(name: str, began: float, answer: str) -> None:
        now = clock()
        if FROM <= now < UNTIL:
            seen.append((name, now - began, answer))


def _write_record() -> None:
    while clock() < FROM:
        gevent.sleep(0.05)
    cpu["before"] = time.process_time()
    while clock() < UNTIL:
        gevent.sleep(0.05)
    used = time.process_time() - cpu["before"]
    record = {"seen": seen, "client_cpu": used / (UNTIL - FROM)}
    path = FOLDER / f"{os.getpid()}.json"
    path.with_suffix(".part").write_text(json.dumps(record))
    path.with_suffix(".part").rename(path)


def _end_with_the_benchmark() -> None:
    """If it was killed, nobody ends Locust, and its load would disturb the next run."""
    while Path(f"/proc/{PARENT}").exists():
        gevent.sleep(0.5)
    os._exit(1)


@events.init.add_listener  # type: ignore[untyped-decorator]
def _start(environment: Any, **_: Any) -> None:
    gevent.spawn(_end_with_the_benchmark)
    if not isinstance(environment.runner, MasterRunner):
        gevent.spawn(_write_record)
