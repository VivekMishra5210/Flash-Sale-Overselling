"""chaos.py destroys data on purpose, so it must refuse everything that is not its own. Docker is
replaced here by an answer book: nothing on this computer is touched."""

import json
import re
from collections.abc import Mapping, Sequence
from typing import Any

import pytest

from benchmark.chaos_stack import PORTS, PROJECT, REPOSITORY, ChaosStack, Refused

LOCAL = "unix:///var/run/docker.sock"


class FakeDocker:
    def __init__(self) -> None:
        self.host = LOCAL
        self.containers = [container("redis", "id-redis", running=False)]
        self.volumes = [{"Name": "chaos_data", "Labels": {"com.docker.compose.project": PROJECT}}]
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, command: Sequence[str], env: Mapping[str, str]) -> str:
        self.calls.append((list(command), dict(env)))
        match command[1:3]:
            case ["context", "inspect"]:
                return self.host + "\n"
            case ["ps", _]:
                return "\n".join(item["Id"] for item in self.containers)
            case ["volume", "ls"]:
                return "\n".join(str(item["Name"]) for item in self.volumes)
            case ["container", "inspect"]:
                return json.dumps(self.containers)
            case ["volume", "inspect"]:
                return json.dumps(self.volumes)
        return ""

    @property
    def changes(self) -> list[list[str]]:
        """Calls that do more than look."""
        reading = ("context", "ps", "volume", "container")
        return [command[1:] for command, _ in self.calls if command[1] not in reading]


def container(service: str, id_: str, running: bool = True, **labels: str) -> dict[str, Any]:
    return {
        "Id": id_,
        "State": {"Running": running},
        "Mounts": [{"Name": "chaos_data", "Destination": "/data"}],
        "Config": {
            "Image": "redis:7-alpine",
            "Labels": {
                "com.docker.compose.project": PROJECT,
                "com.docker.compose.project.working_dir": str(REPOSITORY),
                "com.docker.compose.service": service,
            }
            | {f"com.docker.compose.{key}": value for key, value in labels.items()},
        },
    }


def stack(docker: FakeDocker, free: bool = True) -> ChaosStack:
    return ChaosStack(run=docker, is_free=lambda _: free)


@pytest.mark.parametrize("project", ["flashguard", "", "flashguard-chaos2", "Flashguard-Chaos"])
def test_no_other_project_is_accepted(project: str) -> None:
    docker = FakeDocker()
    with pytest.raises(Refused):
        ChaosStack(project, run=docker)
    assert docker.calls == []


@pytest.mark.parametrize("host", ["tcp://10.0.0.5:2375", "ssh://me@server", ""])
def test_a_docker_on_another_computer_is_refused(
    host: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DOCKER_HOST", raising=False)
    docker = FakeDocker()
    docker.host = host
    with pytest.raises(Refused):
        stack(docker)
    if host:
        monkeypatch.setenv("DOCKER_HOST", host)
        with pytest.raises(Refused):
            stack(FakeDocker())


ACTIONS = ["up", "kill", "start", "delete_redis_data", "down"]


def act(chaos: ChaosStack, action: str) -> None:
    arguments: dict[str, Any] = {"up": [{}], "kill": ["redis"], "start": ["redis"]}
    getattr(chaos, action)(*arguments.get(action, []))


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize(
    "label", [{"project": "flashguard"}, {"project.working_dir": "/somewhere/else"}]
)
def test_containers_with_other_labels_are_never_touched(action: str, label: dict[str, str]) -> None:
    """Even if Docker's own filter let them through."""
    docker = FakeDocker()
    docker.containers = [container("redis", "id-redis", running=False, **label)]
    with pytest.raises(Refused):
        act(stack(docker), action)
    assert docker.changes == []


@pytest.mark.parametrize("action", ["kill", "start", "delete_redis_data"])
@pytest.mark.parametrize("copies", [0, 2])
def test_an_unexpected_number_of_containers_is_refused(action: str, copies: int) -> None:
    docker = FakeDocker()
    docker.containers = [container("redis", f"id-{n}", running=False) for n in range(copies)]
    with pytest.raises(Refused):
        act(stack(docker), action)
    assert docker.changes == []


def test_containers_are_addressed_by_id() -> None:
    docker = FakeDocker()
    stack(docker).kill("redis")
    assert docker.changes == [["kill", "id-redis"]]


@pytest.mark.parametrize("problem", ["running", "volume of another project", "no volume"])
def test_only_its_own_stopped_redis_loses_its_data(problem: str) -> None:
    docker = FakeDocker()
    if problem == "running":
        docker.containers[0]["State"]["Running"] = True
    elif problem == "no volume":
        docker.containers[0]["Mounts"] = []
    else:
        docker.containers[0]["Mounts"][0]["Name"] = "flashguard_redisdata"
    with pytest.raises(Refused):
        stack(docker).delete_redis_data()
    assert docker.changes == []


def test_deleting_the_data_names_exactly_that_volume() -> None:
    docker = FakeDocker()
    stack(docker).delete_redis_data()
    [change] = docker.changes
    assert change[:6] == ["run", "--rm", "--network", "none", "-v", "chaos_data:/data"]


def test_ports_in_use_are_refused() -> None:
    docker = FakeDocker()
    docker.containers = []
    with pytest.raises(Refused, match="15432"):
        stack(docker, free=False).up({})
    assert docker.changes == []


def test_compose_always_gets_the_project_and_nothing_from_env_files(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MOCK_WEBHOOK_SECRET", "real")
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "flashguard")
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://real")
    docker = FakeDocker()
    chaos = stack(docker)
    chaos.up({"INVENTORY_STRATEGY": "atomic"})
    chaos.down()
    composed = [(command, env) for command, env in docker.calls if command[1] == "compose"]
    assert len(composed) == 2
    for command, env in composed:
        assert command[2:4] == ["-p", PROJECT]
        assert command[command.index("--env-file") + 1] == "/dev/null"
        assert not {"MOCK_WEBHOOK_SECRET", "COMPOSE_PROJECT_NAME", "DATABASE_URL"} & set(env)
        assert {name: env[name] for name in PORTS} == {k: str(v) for k, v in PORTS.items()}


@pytest.mark.parametrize("action", ["stop", "pause", "unpause", "logs"])
def test_every_action_is_for_our_own_container_only(action: str) -> None:
    docker = FakeDocker()
    stack = ChaosStack(run=docker, is_free=lambda _: True)
    getattr(stack, action)("redis")
    assert docker.changes == [[action, "id-redis"]]
    label = "com.docker.compose.project.working_dir"
    docker.containers[0]["Config"]["Labels"][label] = "/somewhere/else"
    with pytest.raises(Refused):
        getattr(stack, action)("redis")
    assert len(docker.changes) == 1


def test_its_ports_are_not_those_of_the_dev_stack() -> None:
    text = (REPOSITORY / "docker-compose.yml").read_text()
    published = re.findall(r'- "127\.0\.0\.1:\$\{(\w+):-(\d+)\}:\d+"', text)
    assert len(published) == text.count("127.0.0.1:${")
    names = {name for name, _ in published}
    defaults = {int(port) for _, port in published}
    assert defaults == {3000, 5432, 6379, 8000, 8001, 8002, 8003, 8080, 9090}
    assert names == set(PORTS)  # so every port is really moved
    assert not defaults & set(PORTS.values())
