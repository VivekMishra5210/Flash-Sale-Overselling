"""The proof that runs in CI: 300 buyers for 20 units, against the real stack.

    uv run python -m benchmark.proof [--runs 1] [--strategies ...]

Every correct strategy must pass `benchmark.burst --strict`. Then `naive`, with a delay in its race,
must fail it, and with the exit code for "an invariant is violated": a check that nobody has ever
seen fail proves nothing. Times are printed and never judged.

It restarts the api and the workers of the stack that `make up` has started, once per strategy, and
leaves them running with the last one.
"""

import argparse
import os
import subprocess
import sys

from benchmark.chaos_stack import REPOSITORY
from benchmark.scenarios import CORRECT

BUYERS, UNITS = 300, 20
VIOLATED = 3  # see benchmark/burst.py
EXPECTED = {**dict.fromkeys(CORRECT, 0), "naive": VIOLATED}


def start(strategy: str) -> None:
    env = os.environ | {"INVENTORY_STRATEGY": strategy, "NAIVE_RACE_DELAY_MS": "50"}
    command = ["docker", "compose", "--profile", "core", "up", "-d", "--no-build", "--wait"]
    subprocess.run(command, cwd=REPOSITORY, env=env, check=True)


def burst(strategy: str) -> int:
    api_port = os.environ.get("API_PORT", "8000")
    return subprocess.run(
        [sys.executable, "-m", "benchmark.burst", "--strict", "--requests", str(BUYERS),
         "--units", str(UNITS), "--duplicates", "2", "--expect-strategy", strategy,
         "--url", f"http://127.0.0.1:{api_port}"],
        cwd=REPOSITORY, check=False,
    ).returncode  # fmt: skip


def main() -> int:
    parser = argparse.ArgumentParser(description="Correct strategies pass, naive is caught.")
    parser.add_argument("--runs", type=int, default=1, help="bursts per strategy")
    parser.add_argument("--strategies", nargs="+", choices=list(EXPECTED), default=list(EXPECTED))
    args = parser.parse_args()
    surprises = []
    for strategy in args.strategies:
        start(strategy)
        for number in range(1, args.runs + 1):
            code, wanted = burst(strategy), EXPECTED[strategy]
            verdict = "as it must be" if code == wanted else f"but {wanted} was expected"
            sys.stdout.write(f"=== {strategy}, run {number}: exit code {code}, {verdict}\n\n")
            sys.stdout.flush()
            if code != wanted:
                surprises.append(f"{strategy} run {number}: {code}, not {wanted}")
    sys.stdout.write("\n".join(surprises) or "Everything is as it must be.")
    sys.stdout.write("\n")
    return 1 if surprises else 0


if __name__ == "__main__":
    sys.exit(main())
