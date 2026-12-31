"""Load from several processes, because one Python process is soon the slowest part itself.

`burst` splits benchmark.burst's requests over processes that all start at the same moment, and says
how busy each was. A result only counts if the client was not the limit (benchmark/scale.py checks).
"""

import asyncio
import json
import multiprocessing
import socket
import struct
import time
import uuid
from collections import Counter
from collections.abc import Callable, Mapping
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from typing import Any

from app.observability.metrics import clock
from benchmark.burst import Answer, fire, raise_open_file_limit

STAMPEDE_TIMEOUT_S = 120
OPENED_AT_ONCE = 50  # connections, per process


@dataclass(frozen=True, slots=True)
class Burst:
    answers: list[Answer]
    seconds: float  # from the first request to the last answer of any process
    client_cpu: list[float]  # share of one core, per process

    @property
    def per_second(self) -> float:
        return len(self.answers) / self.seconds


_barrier: Any = None  # in each client process: all wait here until the last one is ready


def _set_barrier(barrier: Any) -> None:
    global _barrier
    _barrier = barrier


def in_processes[T](work: Callable[..., T], arguments: list[tuple[Any, ...]]) -> list[T]:
    """One new process per entry. `spawn`: nothing of this process's event loop is copied."""
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(len(arguments))
    with ProcessPoolExecutor(len(arguments), context, _set_barrier, (barrier,)) as pool:
        return [future.result() for future in [pool.submit(work, *args) for args in arguments]]


def _share(url: str, sale_id: uuid.UUID, requests: int) -> tuple[list[Answer], float, float, float]:
    raise_open_file_limit(requests + 256)
    _barrier.wait(30)
    cpu = time.process_time()
    answers, seconds = asyncio.run(fire(url, sale_id, requests, 1))
    ended = clock()  # the same in all processes, and it never jumps
    used = (time.process_time() - cpu) / seconds
    return [copies[0] for copies in answers], ended - seconds, ended, used


def burst(url: str, sale_id: uuid.UUID, requests: int, processes: int) -> Burst:
    """Blocks; call it with asyncio.to_thread."""
    shares = [requests // processes + (i < requests % processes) for i in range(processes)]
    results = in_processes(_share, [(url, sale_id, share) for share in shares])
    return Burst(
        answers=[answer for answers, _, _, _ in results for answer in answers],
        seconds=max(ended for _, _, ended, _ in results) - min(began for _, began, _, _ in results),
        client_cpu=[round(cpu, 2) for _, _, _, cpu in results],
    )


@dataclass(frozen=True, slots=True)
class Stampede:
    outcomes: Counter[str]  # "201", "409 SOLD_OUT", "no answer: ..."
    waits: list[float]  # per buyer, from the start to the final answer
    seconds: float  # from the start to the last answer of any process
    client_cpu: float  # the busiest process, share of one core

    @property
    def per_second(self) -> float:
        return len(self.waits) / self.seconds


async def _one_buyer(
    connection: "Connection", path: str, start: asyncio.Event
) -> tuple[str, float]:
    buyer = uuid.uuid4().hex
    headers = {"X-Customer-Id": buyer, "Idempotency-Key": buyer}
    await start.wait()
    began = clock()
    try:
        async with asyncio.timeout(STAMPEDE_TIMEOUT_S):
            status, answer = await connection.request("POST", path, headers, {"quantity": 1})
        outcome = "201" if status == 201 else f"{status} {(answer or {}).get('code', '')}".strip()
    except (OSError, EOFError, TimeoutError, ValueError) as exc:
        outcome = f"no answer: {type(exc).__name__}"
    finally:
        connection.close(at_once=True)
    return outcome, clock() - began


async def _get_through(connection: "Connection") -> None:
    """Open it, and prove with a small request that it is not only in some waiting line. Not part of
    what is measured, so it may take several attempts."""
    for _ in range(50):
        try:
            async with asyncio.timeout(10):
                await connection.request("GET", "/healthz", {})
            return
        except (OSError, EOFError, TimeoutError):
            await asyncio.sleep(0.2)
    raise RuntimeError("no connection to the server")


def _run_here(
    host: str, port: int, path: str, buyers: int
) -> tuple[list[tuple[str, float]], float, float, float]:
    raise_open_file_limit(buyers + 256)

    async def everybody() -> tuple[list[tuple[str, float]], float, float, float]:
        start = asyncio.Event()
        connections = [Connection(host, port) for _ in range(buyers)]
        for first in range(0, buyers, OPENED_AT_ONCE):
            some = connections[first : first + OPENED_AT_ONCE]
            await asyncio.gather(*(_get_through(one) for one in some))
        tasks = [asyncio.create_task(_one_buyer(one, path, start)) for one in connections]
        await asyncio.sleep(0)  # let every buyer reach the start line
        await asyncio.to_thread(_barrier.wait, 120)
        cpu, began = time.process_time(), clock()
        start.set()
        found = await asyncio.gather(*tasks)
        ended = clock()
        return found, began, ended, (time.process_time() - cpu) / (ended - began)

    return asyncio.run(everybody())


def stampede(host: str, port: int, sale_id: uuid.UUID, buyers: int, processes: int) -> Stampede:
    """All buyers send one request at the same moment, each on a connection of their own that is
    already open, as a browser's is when the page has loaded. Blocks; use asyncio.to_thread.

    `burst` also opens the connections in that moment. With 5,000 of them that measured the waiting
    line of Docker's port forwarder (4,096) and not the API: the rest were dropped and tried again
    seconds later, even against a server that does nothing."""
    path = f"/v1/sales/{sale_id}/reservations"
    shares = [buyers // processes + (i < buyers % processes) for i in range(processes)]
    results = in_processes(_run_here, [(host, port, path, share) for share in shares])
    answers = [answer for found, _, _, _ in results for answer in found]
    return Stampede(
        outcomes=Counter(outcome for outcome, _ in answers),
        waits=[wait for _, wait in answers],
        seconds=max(ended for _, _, ended, _ in results) - min(began for _, began, _, _ in results),
        client_cpu=max(cpu for _, _, _, cpu in results),
    )


class Connection:
    """One keep-alive connection, as a buyer's browser has. Much cheaper than httpx, which matters
    with thousands of them. Only what our own API and nginx send is understood."""

    def __init__(self, host: str, port: int) -> None:
        self._address = (host, port)
        self._streams: tuple[asyncio.StreamReader, asyncio.StreamWriter] | None = None

    async def request(
        self, method: str, path: str, headers: Mapping[str, str], body: Any = None
    ) -> tuple[int, Any]:
        """(status, JSON). OSError or EOFError if there is no answer."""
        payload = b"" if body is None else json.dumps(body).encode()
        lines = [f"{method} {path} HTTP/1.1", "Host: bench", f"Content-Length: {len(payload)}"]
        lines += [f"{name}: {value}" for name, value in headers.items()]
        if payload:
            lines.append("Content-Type: application/json")
        message = "\r\n".join([*lines, "", ""]).encode() + payload
        if self._streams is not None and self._streams[0].at_eof():
            self.close()  # the server has closed it while it was idle
        if self._streams is None:
            self._streams = await asyncio.open_connection(*self._address)
        reader, writer = self._streams
        try:
            writer.write(message)
            head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1").lower().split("\r\n")
            fields = dict(line.split(": ", 1) for line in head[1:] if ": " in line)
            answer = await reader.readexactly(int(fields.get("content-length", 0)))
        except BaseException:
            self.close()
            raise
        if fields.get("connection") == "close":
            self.close()
        return int(head[0].split(" ")[1]), json.loads(answer) if answer else None

    def close(self, *, at_once: bool = False) -> None:
        """At once: with a reset, after the answer has arrived. A normal close keeps the port busy
        for a minute, and after some bursts of 5,000 there were hardly any left."""
        if self._streams is not None:
            if at_once:
                linger = struct.pack("ii", 1, 0)
                sock = self._streams[1].get_extra_info("socket")
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, linger)
            self._streams[1].close()
            self._streams = None
