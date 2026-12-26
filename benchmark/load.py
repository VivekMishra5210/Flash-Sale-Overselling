"""Load from several processes, because one Python process is soon the slowest part itself.

`burst` splits benchmark.burst's requests over processes that all start at the same moment, and says
how busy each was. A result only counts if the client was not the limit (benchmark/scale.py checks).
"""

import asyncio
import json
import multiprocessing
import time
import uuid
from collections.abc import Callable, Mapping
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from typing import Any

from benchmark.burst import Answer, fire, raise_open_file_limit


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
    ended = time.monotonic()  # the same clock in all processes, and it never jumps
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

    def close(self) -> None:
        if self._streams is not None:
            self._streams[1].close()
            self._streams = None
