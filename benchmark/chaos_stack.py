"""The Docker side of chaos.py: a Compose stack that is its own and nobody else's.

Everything destructive goes through this file, and it acts only on containers and volumes that
Compose has labelled with the project `flashguard-chaos` AND with this repository. It never looks
for a container by name, and it refuses when anything is not exactly as expected.
"""

import json
import os
import socket
import subprocess
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

PROJECT = "flashguard-chaos"
REPOSITORY = Path(__file__).resolve().parent.parent
PORTS = {
    "POSTGRES_PORT": 15432,
    "REDIS_PORT": 16379,
    "API_PORT": 18000,
    "MOCK_PAYMENT_PORT": 18001,
    "API_B_PORT": 18002,
    "API_C_PORT": 18003,
    "NGINX_PORT": 18080,
    "PROMETHEUS_PORT": 19090,
    "GRAFANA_PORT": 13000,
}
PROJECT_LABEL = "com.docker.compose.project"
DIRECTORY_LABEL = "com.docker.compose.project.working_dir"
SERVICE_LABEL = "com.docker.compose.service"

Run = Callable[[Sequence[str], Mapping[str, str]], str]


class Refused(RuntimeError):
    """Something is not as this script left it, so it does nothing."""


def run_command(command: Sequence[str], env: Mapping[str, str]) -> str:
    done = subprocess.run(
        command, env=dict(env), cwd=REPOSITORY, capture_output=True, text=True, check=False
    )
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(command)} failed:\n{done.stderr[-3000:]}")
    return done.stdout


def port_is_free(port: int) -> bool:
    with socket.socket() as probe:
        return probe.connect_ex(("127.0.0.1", port)) != 0


class ChaosStack:
    def __init__(
        self,
        project: str = PROJECT,
        *,
        run: Run = run_command,
        is_free: Callable[[int], bool] = port_is_free,
    ) -> None:
        if project != PROJECT:
            raise Refused(f"chaos runs only against the project {PROJECT!r}, not {project!r}")
        self._run = run
        self._is_free = is_free
        # Nothing else from this shell: an exported DATABASE_URL must not get in.
        kept = ("PATH", "HOME", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG")
        self._env = {name: os.environ[name] for name in kept if name in os.environ}
        self._require_local_docker()

    def _docker(self, *arguments: str) -> str:
        return self._run(["docker", *arguments], self._env)

    def _compose(self, settings: Mapping[str, str], *arguments: str) -> str:
        env = self._env | {name: str(port) for name, port in PORTS.items()} | dict(settings)
        command = ["docker", "compose", "-p", PROJECT, "-f", str(REPOSITORY / "docker-compose.yml")]
        # The empty file replaces .env, which can hold real payment keys.
        command += ["--env-file", os.devnull, "--profile", "core", "--profile", "chaos"]
        return self._run([*command, *arguments], env)

    def _require_local_docker(self) -> None:
        # DOCKER_HOST wins over the context, so both are looked at.
        host = self._env.get("DOCKER_HOST") or self._docker(
            "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"
        )
        if not host.strip().startswith("unix://"):
            raise Refused(f"Docker is not on this computer: {host.strip()}")

    def _labelled(self, kind: str) -> list[dict[str, Any]]:
        """Containers or volumes of our project; refuses if one belongs to another directory."""
        listing = ["ps", "-a", "-q"] if kind == "container" else ["volume", "ls", "-q"]
        ids = self._docker(*listing, "--filter", f"label={PROJECT_LABEL}={PROJECT}").split()
        if not ids:
            return []
        found: list[dict[str, Any]] = json.loads(self._docker(kind, "inspect", *ids))
        for item in found:
            labels = item["Config"]["Labels"] if kind == "container" else item["Labels"]
            if labels.get(PROJECT_LABEL) != PROJECT:
                raise Refused(f"{kind} {item.get('Id') or item.get('Name')} is not ours")
            # Compose does not label volumes with the directory.
            if kind == "container" and labels.get(DIRECTORY_LABEL) != str(REPOSITORY):
                raise Refused(
                    f"a project {PROJECT!r} exists from {labels.get(DIRECTORY_LABEL)!r}, "
                    f"not from {str(REPOSITORY)!r}"
                )
        return found

    def container(self, service: str) -> dict[str, Any]:
        found = [
            item
            for item in self._labelled("container")
            if item["Config"]["Labels"].get(SERVICE_LABEL) == service
        ]
        if len(found) != 1:
            raise Refused(f"expected one container for {service!r}, found {len(found)}")
        return found[0]

    def up(self, settings: Mapping[str, str], *, build: bool = True) -> None:
        """Start it, or change only the containers whose settings changed. Building gives an image
        a new id even if nothing in it changed."""
        if not self._labelled("container"):
            taken = [port for port in PORTS.values() if not self._is_free(port)]
            if taken:
                raise Refused(f"ports in use by something else: {taken}")
        self._compose(settings, "up", "-d", "--build" if build else "--no-build", "--wait")

    def kill(self, service: str) -> None:
        self._docker("kill", self.container(service)["Id"])

    def stop(self, service: str) -> None:
        """Politely: SIGTERM first, as in an update."""
        self._docker("stop", self.container(service)["Id"])

    def pause(self, service: str) -> None:
        """Frozen: it still accepts connections, and never answers."""
        self._docker("pause", self.container(service)["Id"])

    def unpause(self, service: str) -> None:
        self._docker("unpause", self.container(service)["Id"])

    def logs(self, service: str) -> str:
        return self._docker("logs", self.container(service)["Id"])

    def cpu_seconds(self, services: Sequence[str]) -> dict[str, float]:
        """Used so far, by all processes of each container."""
        used = {}
        for service in services:
            read = ("exec", self.container(service)["Id"], "cat", "/sys/fs/cgroup/cpu.stat")
            used[service] = int(self._docker(*read).split()[1]) / 1e6
        return used

    def containers(self) -> list[dict[str, Any]]:
        """What Docker knows about each of ours."""
        return self._labelled("container")

    def run_in(self, service: str, *command: str) -> str:
        return self._docker("exec", self.container(service)["Id"], *command)

    def start(self, service: str) -> None:
        self._docker("start", self.container(service)["Id"])

    def delete_redis_data(self) -> None:
        """Only while Redis is stopped, and only the volume mounted in our own container."""
        redis = self.container("redis")
        if redis["State"]["Running"]:
            raise Refused("Redis is still running")
        mounted = [mount["Name"] for mount in redis["Mounts"] if mount["Destination"] == "/data"]
        ours = [volume["Name"] for volume in self._labelled("volume")]
        if len(mounted) != 1 or mounted[0] not in ours:
            raise Refused(f"the data of Redis is in {mounted}, which is not a volume of ours")
        image = redis["Config"]["Image"]
        self._docker(
            "run", "--rm", "--network", "none", "-v", f"{mounted[0]}:/data", image,
            "find", "/data", "-mindepth", "1", "-delete",
        )  # fmt: skip

    def down(self) -> None:
        """Remove its containers, network, volumes and the images built for it."""
        self._labelled("container")  # refuses if they are not ours
        self._compose({}, "down", "--volumes", "--rmi", "local")
