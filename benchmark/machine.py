"""What the computer did during a run: power, sleep, clock, and who used the CPU.

Durations come from CLOCK_MONOTONIC_RAW (`clock`). On the WSL laptop where this was built, the usual
clocks of Python were up to 9% too slow; docs/phases/phase-9.md, question 5. There, every run is
also compared with the clock of Windows.
"""

import base64
import json
import os
import platform
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from app.observability.metrics import clock

POWERSHELL = Path("/mnt/c/windows/System32/WindowsPowerShell/v1.0/powershell.exe")
PULSE_S = 0.1
# The control group of the Docker engine: Docker Desktop on WSL, and Docker on a normal Linux.
_CGROUPS = Path("/sys/fs/cgroup")
_DOCKER = (_CGROUPS / "restricted" / "cpu.stat", _CGROUPS / "system.slice/docker.service/cpu.stat")
# Answers every line it gets. The hypervisor's counters tell the virtual machine, which is WSL and
# so also Docker, apart from everything else on Windows. They are in 100 ns, for all cores together.
_WINDOWS = """
Add-Type -AssemblyName System.Windows.Forms
$class = 'Win32_PerfRawData_HvStats_HyperVHypervisorLogicalProcessor'
while ([Console]::In.ReadLine()) {
  $before = [Diagnostics.Stopwatch]::GetTimestamp()
  $cpu = Get-CimInstance $class -Filter "Name='_Total'" -ErrorAction SilentlyContinue
  $os = Get-CimInstance Win32_OperatingSystem -ErrorAction SilentlyContinue
  $power = [System.Windows.Forms.SystemInformation]::PowerStatus.PowerLineStatus
  $all = $null; $guest = $null
  if ($cpu) { $all = [string]$cpu.PercentTotalRunTime; $guest = [string]$cpu.PercentGuestRunTime }
  $now = [Diagnostics.Stopwatch]::GetTimestamp()
  [Console]::Out.WriteLine((ConvertTo-Json -Compress @{ now = [string]$now;
    frequency = [string][Diagnostics.Stopwatch]::Frequency; all = $all; guest = $guest;
    memory_kb = [string]$os.TotalVisibleMemorySize; free_kb = [string]$os.FreePhysicalMemory;
    power = [string]$power; cores = [Environment]::ProcessorCount }))
}
"""


@dataclass(frozen=True, slots=True)
class Sample:
    at: float
    vm_busy_s: float  # CPU seconds used so far by everything in this Linux
    docker_busy_s: float  # by the Docker engine itself, which passes on every request; in vm_busy_s
    windows_at: float | None = None
    windows_busy_s: float | None = None  # by everything outside the virtual machine
    on_mains: bool | None = None
    windows_memory_mb: tuple[int, int] | None = None  # total, free; WSL is one of its programs


@dataclass(frozen=True, slots=True)
class Usage:
    seconds: float
    vm_busy_s: float
    docker_busy_s: float
    windows_busy_s: float | None
    clock_error: float | None
    on_mains: bool | None
    pulse_gap_s: float
    least_free_memory_mb: int
    windows_memory_mb: tuple[int, int] | None  # total, and the least that was free


def on_wsl() -> bool:
    return "microsoft" in platform.release().lower()


def _busy_seconds() -> float:
    user, nice, system, _idle, _waiting, irq, softirq, steal = (
        int(ticks) for ticks in Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:9]
    )
    return (user + nice + system + irq + softirq + steal) / os.sysconf("SC_CLK_TCK")


def _docker_seconds() -> float:
    """0 if it cannot be read: then the engine counts as another program, the strict side."""
    for path in _DOCKER:
        if path.exists():
            values = dict(line.split() for line in path.read_text().splitlines())
            return int(values["usage_usec"]) / 1e6
    return 0.0


def _memory_mb(name: str) -> int:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith(f"{name}:"):
            return int(line.split()[1]) // 1024
    raise RuntimeError(f"no {name} in /proc/meminfo")


def _linux_on_mains() -> bool | None:
    """A computer without a battery is on mains."""
    supplies = [
        (folder / "type", folder / "online") for folder in Path("/sys/class/power_supply").glob("*")
    ]
    kinds = {kind.read_text().strip(): online for kind, online in supplies if kind.exists()}
    if "Battery" not in kinds:
        return True
    return kinds["Mains"].read_text().strip() == "1" if "Mains" in kinds else None


class Machine:
    """Keeps one PowerShell open on WSL, because starting it takes longer than some runs."""

    def __init__(self) -> None:
        self._windows: subprocess.Popen[str] | None = None
        if on_wsl() and POWERSHELL.exists():
            script = base64.b64encode(_WINDOWS.encode("utf-16le")).decode()
            self._windows = subprocess.Popen(
                [str(POWERSHELL), "-NoProfile", "-EncodedCommand", script],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
            )  # fmt: skip
            self.sample()  # the first answer takes seconds

    def close(self) -> None:
        if self._windows is not None:
            self._windows.kill()
            self._windows.wait()

    def _ask_windows(self) -> tuple[float, dict[str, Any]]:
        assert self._windows is not None and self._windows.stdin and self._windows.stdout
        self._windows.stdin.write("now\n")
        self._windows.stdin.flush()
        line = self._windows.stdout.readline()
        # Windows reads its clock last, so its moment is now.
        return clock(), json.loads(line)

    def sample(self) -> Sample:
        if self._windows is None:
            return Sample(
                clock(), _busy_seconds(), _docker_seconds(),
                on_mains=None if on_wsl() else _linux_on_mains(),
            )  # fmt: skip
        at, said = self._ask_windows()
        outside = None
        if said["all"] is not None:
            outside = (int(said["all"]) - int(said["guest"])) / 1e7
        return Sample(
            at,
            _busy_seconds(),
            _docker_seconds(),
            int(said["now"]) / int(said["frequency"]),
            outside,
            {"Online": True, "Offline": False}.get(said["power"]),
            (int(said["memory_kb"]) // 1024, int(said["free_kb"]) // 1024)
            if said["memory_kb"] and said["free_kb"]
            else None,
        )

    def usage(self, before: Sample, after: Sample, gap_s: float = 0, memory_mb: int = 0) -> Usage:
        seconds = after.at - before.at
        error = outside = None
        if before.windows_at is not None and after.windows_at is not None:
            error = seconds / (after.windows_at - before.windows_at) - 1
        if before.windows_busy_s is not None and after.windows_busy_s is not None:
            outside = after.windows_busy_s - before.windows_busy_s
        mains = {before.on_mains, after.on_mains}
        return Usage(
            seconds=seconds,
            vm_busy_s=after.vm_busy_s - before.vm_busy_s,
            docker_busy_s=after.docker_busy_s - before.docker_busy_s,
            windows_busy_s=outside,
            clock_error=error,
            on_mains=None if None in mains else mains == {True},
            pulse_gap_s=gap_s,
            least_free_memory_mb=memory_mb,
            windows_memory_mb=min(before.windows_memory_mb, after.windows_memory_mb)
            if before.windows_memory_mb and after.windows_memory_mb
            else None,
        )

    def wait_until_quiet(self, most: float, seconds: float, patience_s: float) -> float:
        """Until everything together uses less than `most` of the CPU for `seconds`. Returns the
        use; RuntimeError if that does not happen in time."""
        deadline = clock() + patience_s
        before = self.sample()
        while True:
            time.sleep(seconds)
            after = self.sample()
            used = self.usage(before, after)
            share = (used.vm_busy_s + (used.windows_busy_s or 0)) / used.seconds / cores()
            if share < most and used.on_mains:
                return share
            if clock() > deadline:
                raise RuntimeError(
                    f"the computer is not quiet: {share:.0%} of the CPU is in use, "
                    f"mains power: {used.on_mains}. Close other programs, then continue with "
                    "--resume."
                )
            before = after


def memory(usage: Usage) -> dict[str, dict[str, int] | None]:
    """For the result file; no rule looks at it. Linux is asked every 100 ms, Windows before and
    after the run. "Free" includes what the file cache would give back."""
    windows = usage.windows_memory_mb
    return {
        "linux": {"total": _memory_mb("MemTotal"), "least_free": usage.least_free_memory_mb},
        "windows": None if windows is None else {"total": windows[0], "least_free": windows[1]},
    }


def cores() -> int:
    return os.cpu_count() or 1


class Watch:
    """Looks at the computer while inside. The pulse is a thread: a run must not block it."""

    def __init__(self, machine: Machine) -> None:
        self._machine = machine
        self._stop = threading.Event()
        self._gap_s = 0.0
        self._memory_mb = _memory_mb("MemAvailable")
        self._pulse = threading.Thread(target=self._beat, daemon=True)
        self.usage: Usage | None = None

    def _beat(self) -> None:
        last = clock()
        while not self._stop.wait(PULSE_S):
            now = clock()
            self._gap_s = max(self._gap_s, now - last)
            last = now
            self._memory_mb = min(self._memory_mb, _memory_mb("MemAvailable"))
        self._gap_s = max(self._gap_s, clock() - last)

    def __enter__(self) -> "Watch":
        self._before = self._machine.sample()
        self._pulse.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._pulse.join()
        after = self._machine.sample()
        self.usage = self._machine.usage(self._before, after, self._gap_s, self._memory_mb)


def describe() -> dict[str, Any]:
    """For the result file. Never the name of the computer or of a user."""
    model = next(
        (
            line.split(":", 1)[1].strip()
            for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")
        ),
        platform.machine(),
    )
    docker = subprocess.run(
        ["docker", "version", "--format", "{{.Server.Version}}"],
        capture_output=True, text=True, check=False,
    )  # fmt: skip
    return {
        "cpu": model,
        "threads": cores(),
        "memory_mb": _memory_mb("MemTotal"),
        "kernel": platform.release(),
        "wsl": on_wsl(),
        "docker": docker.stdout.strip(),
        "python": platform.python_version(),
    }
