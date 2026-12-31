"""When a benchmark run is rejected. Decided and committed before the first result existed.

A run is rejected only for what happened to the machine or to the load generator, never for what the
system under test did: `Evidence` has no field for speed, errors or violated invariants, so no rule
can look at them.

Changing a rule makes older results incomparable: raise VERSION, and measure everything again.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field

# 2 (approved by the owner on 2026-12-27, before the final measurement): the Docker engine no longer
# counts as "other programs". It passes on every request, so its work belongs to the run, and
# version 1 would have rejected a strategy for being fast. It is recorded separately in every run
# (`other_cores.docker`). The limit itself is unchanged. See docs/phases/phase-9.md, question 4.
VERSION = 2

LONGEST_PULSE_GAP_S = 1.0
MOST_CPU_FOR_OTHERS = 0.15  # of the whole computer, on average during the run
MOST_CLOCK_ERROR = 0.005
MOST_CLIENT_CPU = 0.70  # of one core, for the busiest process
MOST_OF_CLIENT_CEILING = 0.50
REPEATS_PER_CELL = 2  # for all rounds of one scenario and strategy together


@dataclass(frozen=True, slots=True)
class Evidence:
    """None: it could not be measured."""

    on_mains: bool | None
    pulse_gap_s: float  # the longest pause of a loop that wakes up every 100 ms
    others_cpu: float | None  # used by anything but the containers, Docker, the client; 1.0 = all
    on_wsl: bool  # then there is a second clock to compare with, and it must be compared
    clock_error: float | None  # against the clock of Windows
    client_cpu: float  # the busiest client process, share of one core
    client_share: float  # reached rate / the rate the client reaches against a constant answer
    expected_images: Mapping[str, str] = field(default_factory=dict)  # built from the commit
    running_images: Mapping[str, str] = field(default_factory=dict)


def rejections(run: Evidence) -> list[str]:
    """Empty = the run counts."""
    found = []
    if run.on_mains is None:
        found.append("nobody knows whether the computer was on mains power")
    elif not run.on_mains:
        found.append("the computer ran on its battery")
    if run.pulse_gap_s > LONGEST_PULSE_GAP_S:
        found.append(f"the computer slept or froze for {run.pulse_gap_s:.2f} s")
    if run.others_cpu is None:
        found.append("the CPU use of other programs is unknown")
    elif run.others_cpu > MOST_CPU_FOR_OTHERS:
        found.append(f"other programs used {run.others_cpu:.1%} of the CPU")
    if run.clock_error is not None and abs(run.clock_error) > MOST_CLOCK_ERROR:
        found.append(f"the clock was wrong by {run.clock_error:.2%}")
    elif run.clock_error is None and run.on_wsl:
        found.append("the clock could not be compared with Windows")
    if run.client_cpu > MOST_CLIENT_CPU:
        found.append(f"a process of the client used {run.client_cpu:.0%} of a core")
    if run.client_share > MOST_OF_CLIENT_CEILING:
        found.append(f"the client was at {run.client_share:.0%} of what it can do")
    if not run.expected_images or run.running_images != run.expected_images:
        found.append("the containers do not run the images built from the commit")
    return found
