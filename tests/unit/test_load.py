"""The load generator itself: wrong numbers from it would look like results."""

import asyncio
import os
import uuid
from collections.abc import AsyncIterator

import pytest

from benchmark import load
from benchmark.load import Connection, burst, in_processes
from benchmark.waiting_room import quantiles


class Server:
    """Answers 409 to everything, and counts."""

    def __init__(self) -> None:
        self.connections = 0
        self.requests: list[str] = []
        self.close_after_answer = False
        self.port = 0

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        try:
            while True:
                head = (await reader.readuntil(b"\r\n\r\n")).decode()
                length = head.lower().split("content-length: ")[1].split("\r\n")[0]
                body = await reader.readexactly(int(length))
                self.requests.append(head.split("\r\n")[0] + " " + body.decode())
                answer = b'{"code":"SOLD_OUT"}'
                close = b"connection: close\r\n" if self.close_after_answer else b""
                writer.write(
                    b"HTTP/1.1 409 Conflict\r\nContent-Length: %d\r\n%s\r\n%s"
                    % (len(answer), close, answer)
                )
                if self.close_after_answer:
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        writer.close()


@pytest.fixture
async def server() -> AsyncIterator[Server]:
    server = Server()
    listening = await asyncio.start_server(server.handle, "127.0.0.1", 0, backlog=1000)
    server.port = listening.sockets[0].getsockname()[1]
    async with listening:
        yield server


async def test_a_connection_is_kept_and_opened_again_when_closed(server: Server) -> None:
    connection = Connection("127.0.0.1", server.port)
    for _ in range(2):
        answer = await connection.request("POST", "/a", {"X": "y"}, {"q": 1})
        assert answer == (409, {"code": "SOLD_OUT"})
    assert server.requests[0] == 'POST /a HTTP/1.1 {"q": 1}'
    assert server.connections == 1
    server.close_after_answer = True
    for _ in range(2):
        assert (await connection.request("GET", "/b", {}))[0] == 409
    assert server.connections == 2
    connection.close()


async def test_a_burst_sends_every_request_once(server: Server) -> None:
    result = await asyncio.to_thread(burst, f"http://127.0.0.1:{server.port}", uuid.uuid4(), 101, 3)
    assert len(result.answers) == len(server.requests) == 101
    assert {answer.outcome for answer in result.answers} == {"409 SOLD_OUT"}
    assert len(result.client_cpu) == 3
    assert result.per_second == pytest.approx(101 / result.seconds)


def _who(_: int) -> int:
    # As the real jobs do. Without it a fast worker can finish one job and take a second one before
    # the last worker has started. If the jobs do not all run at once, this fails after 30 s.
    load._barrier.wait(30)
    return os.getpid()


def test_work_is_really_done_in_different_processes() -> None:
    found = in_processes(_who, [(i,) for i in range(3)])
    assert len(set(found)) == 3
    assert os.getpid() not in found


def test_quantiles() -> None:
    assert quantiles([1.0]) == {"count": 1}
    found = quantiles([float(i) for i in range(1, 102)])
    assert (found["count"], found["p50"], found["max"]) == (101, 51, 101)
