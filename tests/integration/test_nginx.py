"""infra/nginx/nginx.conf in a real nginx, in front of two containers that fail on purpose.

The containers are nginx too. `return 444` reads the request and closes the connection without an
answer: from outside, that is an API process that died in the middle of the work. Their logs say how
often a request really arrived. Frozen and killed API containers: benchmark/chaos.py, C3."""

import contextlib
import json
import subprocess
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest

CONFIG = Path(__file__).parent.parent.parent / "infra" / "nginx" / "nginx.conf"
IMAGE = "nginx:1.30-alpine"
FAILING_API = """
events {}
http {
  log_format path '$request_method $uri';
  access_log /dev/stdout path;
  server {
    listen 8000;
    location / { return 200 "$http_x_forwarded_for"; }
    location /dies { return 444; }
    location ~ /queue/dies { return 444; }
    location /busy { return 503 "busy"; }
  }
}
"""


def docker(*arguments: str) -> str:
    done = subprocess.run(["docker", *arguments], capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stderr
    return done.stdout + done.stderr if arguments[0] == "logs" else done.stdout


class Proxy:
    def __init__(self, url: str, name: str, apis: list[str]) -> None:
        self.http = httpx.Client(base_url=url, trust_env=False, timeout=15)
        self.name, self.apis = name, apis

    def arrived(self, line: str) -> int:
        """How often this request reached any of the containers."""
        time.sleep(0.2)
        return sum(docker("logs", api).splitlines().count(line) for api in self.apis)


@pytest.fixture(scope="module")
def proxy(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Proxy]:
    name = f"flashguard-test-nginx-{uuid.uuid4().hex[:8]}"
    config = tmp_path_factory.mktemp("nginx") / "nginx.conf"
    config.write_text(FAILING_API)
    apis = [f"{name}-api{i}" for i in range(2)]
    docker("network", "create", name)
    try:
        for api in apis:
            docker("run", "-d", "--name", api, "--network", name, "--network-alias", "api_pool",
                   "-v", f"{config}:/etc/nginx/nginx.conf:ro", IMAGE)  # fmt: skip
        docker("run", "-d", "--name", name, "--network", name, "-p", "127.0.0.1::8080",
               "-v", f"{CONFIG}:/etc/nginx/nginx.conf:ro", IMAGE)  # fmt: skip
        port = docker("port", name, "8080").strip().rsplit(":", 1)[1]
        found = Proxy(f"http://127.0.0.1:{port}", name, apis)
        deadline = time.monotonic() + 20
        while True:
            try:
                if found.http.get("/start").status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            assert time.monotonic() < deadline, docker("logs", name)
            time.sleep(0.1)
        yield found
        found.http.close()
    finally:
        subprocess.run(["docker", "rm", "-f", name, *apis], capture_output=True, check=False)
        subprocess.run(["docker", "network", "rm", name], capture_output=True, check=False)


def test_a_post_that_was_sent_is_never_repeated(proxy: Proxy) -> None:
    for i in range(3):
        answer = proxy.http.post(f"/dies/post{i}", json={})
        assert answer.status_code == 502
        assert answer.headers["content-type"] == "application/problem+json"
        assert (answer.json()["code"], answer.json()["retryable"]) == ("NO_ANSWER", True)
        assert proxy.arrived(f"POST /dies/post{i}") == 1
    time.sleep(5.5)  # both containers have failed: until nginx tries them again


def test_a_request_that_may_be_repeated_is_tried_on_the_other_container(proxy: Proxy) -> None:
    assert proxy.http.get("/dies/get").status_code == 502
    assert proxy.arrived("GET /dies/get") == 2
    time.sleep(5.5)


def test_an_answer_of_ours_is_passed_on_and_not_repeated(proxy: Proxy) -> None:
    for i in range(4):
        answer = proxy.http.get(f"/busy/{i}")
        assert (answer.status_code, answer.text) == (503, "busy")
        assert proxy.arrived(f"GET /busy/{i}") == 1


def test_polls_are_limited_per_ticket_and_not_per_buyer_address(proxy: Proxy) -> None:
    sale = f"/v1/sales/{uuid.uuid4()}/queue"
    answers = [proxy.http.get(f"{sale}/e.0123") for _ in range(8)]
    codes = [answer.status_code for answer in answers]
    assert codes[:3] == [200, 200, 200] and codes[-1] == 429
    assert answers[-1].json()["code"] == "TOO_MANY_POLLS"
    assert answers[-1].headers["Retry-After"] == "2"
    # Other tickets, joining, and everything else: not limited.
    assert {proxy.http.get(f"{sale}/e.{i}").status_code for i in range(20)} == {200}
    assert {proxy.http.post(sale).status_code for _ in range(20)} == {200}


@pytest.mark.parametrize(("ticket", "polls", "last"), [("e.0123", 8, 429), ("dies.0123", 1, 502)])
def test_a_ticket_is_never_logged_not_even_when_the_poll_fails(
    proxy: Proxy, ticket: str, polls: int, last: int
) -> None:
    """A ticket is the proof of a place. nginx answers a failed poll from another location, and
    writes its log up to a second late: a check without the pause proves nothing."""
    ticket = f"{ticket}{uuid.uuid4().hex}"
    path = f"/v1/sales/{uuid.uuid4()}/queue/{ticket}"
    assert [proxy.http.get(path).status_code for _ in range(polls)][-1] == last
    proxy.http.get(f"/after-{ticket[:4]}")
    time.sleep(1.5)
    log = docker("logs", proxy.name)
    assert f'"/after-{ticket[:4]}"' in log
    assert ticket not in log


def test_the_log_names_the_container(proxy: Proxy) -> None:
    proxy.http.get("/logged", headers={"X-Forwarded-For": "1.2.3.4"})
    time.sleep(1.3)
    lines = [line for line in docker("logs", proxy.name).splitlines() if '"/logged"' in line]
    assert len(lines) == 1
    entry = json.loads(lines[0])
    assert entry["status"] == 200 and entry["container"].endswith(":8000")
    assert proxy.http.get("/", headers={"X-Forwarded-For": "1.2.3.4"}).text != "1.2.3.4"


def test_a_container_that_is_gone_costs_at_most_the_request_under_way(proxy: Proxy) -> None:
    """Last: it stops one of the two. POST as well goes to the other one, because it never arrived.

    One exception: nginx gives up on a request that is connecting to the dead container in the very
    moment when Docker's DNS drops it. Here only one request is under way at any time."""
    docker("kill", proxy.apis[0])
    codes = []
    for _ in range(100):
        began = time.monotonic()
        codes.append(proxy.http.post("/after", json={}).status_code)
        assert time.monotonic() - began < 2
        time.sleep(0.04)
    assert set(codes[-20:]) == {200}
    assert sum(code != 200 for code in codes) <= 1


# Knows one name. Until the file /tmp/moved exists it gives the first address; then it fails once
# (SERVFAIL, as Docker's DNS does now and then while containers are replaced), then the second.
DNS = """
import os, socket, sys
old, new = sys.argv[1:]
failed = False
server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
server.bind(("", 53))
while True:
    query, client = server.recvfrom(512)
    question = query[12:]
    if os.path.exists("/tmp/moved") and not failed:
        failed = True
        server.sendto(query[:2] + b"\\x81\\x82" + query[4:6] + bytes(6) + question, client)
        continue
    address = socket.inet_aton(new if failed else old)
    record = b"\\xc0\\x0c\\x00\\x01\\x00\\x01" + (1).to_bytes(4, "big") + b"\\x00\\x04" + address
    counts = b"\\x00\\x01" + b"\\x00\\x01" + bytes(4)
    server.sendto(query[:2] + b"\\x81\\x80" + counts + question + record, client)
"""


def test_a_failed_lookup_does_not_hide_new_containers(tmp_path: Path) -> None:
    """With nginx's default it asks again only after 30 s, and until then every request goes to
    addresses that are gone, although all containers are healthy."""
    name = f"flashguard-test-dns-{uuid.uuid4().hex[:8]}"
    names = [f"{name}-old", f"{name}-new", f"{name}-dns", name]
    old, new, dns, _ = names
    api_config, config = tmp_path / "api.conf", tmp_path / "nginx.conf"
    api_config.write_text(FAILING_API)
    ours = CONFIG.read_text()
    assert ours.count("resolver 127.0.0.11 ") == 1

    def address(container: str) -> str:
        found = json.loads(docker("inspect", container))[0]["NetworkSettings"]["Networks"]
        return str(found[name]["IPAddress"])

    docker("network", "create", name)
    try:
        for api in (old, new):
            docker("run", "-d", "--name", api, "--network", name,
                   "-v", f"{api_config}:/etc/nginx/nginx.conf:ro", IMAGE)  # fmt: skip
        docker("run", "-d", "--name", dns, "--network", name, "python:3.12-slim-bookworm",
               "python", "-c", DNS, address(old), address(new))  # fmt: skip
        config.write_text(ours.replace("resolver 127.0.0.11 ", f"resolver {address(dns)} "))
        docker("run", "-d", "--name", name, "--network", name, "-p", "127.0.0.1::8080",
               "-v", f"{config}:/etc/nginx/nginx.conf:ro", IMAGE)  # fmt: skip
        port = docker("port", name, "8080").strip().rsplit(":", 1)[1]
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False) as http:

            def reaches(api: str, within_s: float) -> bool:
                deadline = time.monotonic() + within_s
                while time.monotonic() < deadline:
                    path = f"/{uuid.uuid4().hex}"
                    with contextlib.suppress(httpx.HTTPError):
                        http.get(path)
                    time.sleep(0.2)
                    if f"GET {path}" in docker("logs", api):
                        return True
                return False

            assert reaches(old, 20), docker("logs", name)
            docker("exec", dns, "touch", "/tmp/moved")
            assert reaches(new, 10), docker("logs", name)
            assert "could not be resolved (2: Server failure)" in docker("logs", name)
    finally:
        subprocess.run(["docker", "rm", "-f", *names], capture_output=True, check=False)
        subprocess.run(["docker", "network", "rm", name], capture_output=True, check=False)
