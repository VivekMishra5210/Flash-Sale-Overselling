"""Looks for secrets in everything that becomes public with the repository.

    uv run python -m scripts.scan_secrets              # needs Docker, and `gh` for PRs and CI logs
    uv run python -m scripts.scan_secrets --self-test  # does it find planted ones?

It covers every commit of every branch, commit messages, the texts of pull requests and the logs of
CI. Besides the usual formats (gitleaks), it searches for the actual values in your `.env`.
Values are never printed, only where they are. Exits 0 if nothing was found, 1 if something was,
and 2 if a part could not be searched.
"""

import argparse
import json
import random
import string
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

REPOSITORY = Path(__file__).resolve().parent.parent
GITLEAKS = "ghcr.io/gitleaks/gitleaks:v8.30.1"
# Shorter values of .env (numbers, `on`) would be found everywhere.
SHORTEST_SECRET = 8


def run(*command: str, folder: Path = REPOSITORY) -> str:
    done = subprocess.run(command, cwd=folder, capture_output=True, text=True, errors="replace")
    if done.returncode != 0:
        raise RuntimeError(f"{' '.join(command[:4])} failed: {done.stderr.strip()[:300]}")
    return done.stdout


def gitleaks(folder: Path, *command: str) -> list[str]:
    """Where it found something. Its report hides the values already (--redact)."""
    config = (REPOSITORY / ".gitleaks.toml").read_text()
    with tempfile.TemporaryDirectory() as name:
        out = Path(name)
        out.chmod(0o777)  # the container has a user of its own
        (out / "config.toml").write_text(config)
        run(
            *("docker", "run", "--rm", "-v", f"{folder}:/scan:ro", "-v", f"{out}:/out", GITLEAKS),
            *(command[0], "/scan", *command[1:], "--config", "/out/config.toml", "--redact=100"),
            *("--no-banner", "--exit-code", "0"),
            *("--report-format", "json", "--report-path", "/out/found.json"),
        )
        found = json.loads((out / "found.json").read_text() or "[]")
    return [
        f"{f['RuleID']}: {f['File'].removeprefix('/scan/')}:{f['StartLine']} {f['Commit'][:7]}"
        for f in found
    ]


def env_secrets(env_file: Path) -> dict[str, str]:
    """The values in .env that differ from the public ones in .env.example."""
    if not env_file.exists():
        return {}

    def read(path: Path) -> dict[str, str]:
        lines = [line for line in path.read_text().splitlines() if not line.startswith("#")]
        pairs = [line.split("=", 1) for line in lines if "=" in line]
        return {name.strip(): value.strip().strip("'\"") for name, value in pairs}

    public = set(read(REPOSITORY / ".env.example").values())
    return {
        name: value
        for name, value in read(env_file).items()
        if len(value) >= SHORTEST_SECRET and value not in public
    }


def history(folder: Path) -> str:
    """Every commit of every branch with its message, and what each merge changed."""
    return run("git", "log", "--all", "-m", "-p", "--no-color", "--text", folder=folder)


def scan(folder: Path, texts: Path, env_file: Path) -> list[str]:
    log = history(folder)
    (texts / "commit-messages.txt").write_text(run("git", "log", "--all", "-m", folder=folder))
    found = gitleaks(folder, "git", "--log-opts=--all -m") + gitleaks(texts, "dir")
    everything = {"git history": log} | {p.name: p.read_text() for p in texts.iterdir()}
    for name, value in env_secrets(env_file).items():
        found += [f".env {name}: in {place}" for place, t in everything.items() if value in t]
    return sorted(set(found))


def download_texts(texts: Path) -> str:
    """Pull requests with their comments, and the log of every CI run that still has one."""
    fields = "number,title,body,comments,reviews"
    (texts / "pull-requests.json").write_text(
        run("gh", "pr", "list", "--state", "all", "--limit", "1000", "--json", fields)
    )
    query = ("gh", "run", "list", "--limit", "1000", "--json", "databaseId", "--jq")
    runs = run(*query, ".[].databaseId").split()

    def download(number: str) -> bool:
        try:
            (texts / f"ci-{number}.txt").write_text(run("gh", "run", "view", number, "--log"))
        except RuntimeError as failure:
            # Logs disappear after 90 days, and a cancelled run may have none. Neither can leak.
            if "log not found" not in str(failure) and "HTTP 410" not in str(failure):
                raise
            return False
        return True

    with ThreadPoolExecutor(8) as pool:
        with_log = sum(pool.map(download, runs))
    return f"all pull requests, {with_log} of {len(runs)} CI runs (the others have no log)"


def self_test() -> list[str]:
    """Plant a secret in each place and report those that were NOT found. The planted values are
    made here, so that this file does not contain one itself."""

    def made_up(alphabet: str, length: int) -> str:
        return "".join(random.choices(alphabet, k=length))

    aws = "AKIA" + made_up(string.ascii_uppercase + "234567", 16)
    github = "ghp_" + made_up(string.ascii_letters + string.digits, 36)
    own = made_up(string.ascii_lowercase, 20)  # of no known format
    with tempfile.TemporaryDirectory() as name:
        repository, texts = Path(name) / "repository", Path(name) / "texts"
        repository.mkdir()
        texts.mkdir()

        def git(*command: str) -> None:
            run("git", "-c", "user.name=t", "-c", "user.email=t@t", *command, folder=repository)

        git("init", "-q", "-b", "main")
        for number, content in enumerate((f"key = '{aws}'", "removed", f"x: {own}", "removed too")):
            (repository / "settings.txt").write_text(content + "\n")
            git("add", ".")
            git("commit", "-q", "-m", f"{number}")
        (texts / "ci-1.txt").write_text(f"using token {github}\n")
        env_file = Path(name) / "env"
        env_file.write_text(f"MY_SECRET={own}\n")
        found = "\n".join(scan(repository, texts, env_file))
    expected = {
        "deleted from a file, but in the history": "aws-access-token: settings.txt",
        "in a CI log": "github-pat: ci-1.txt",
        "a value of .env": ".env MY_SECRET: in git history",
    }
    return [
        *(f"not found: {what}" for what, line in expected.items() if line not in found),
        *(["a value was printed"] if any(v in found for v in (aws, github, own)) else []),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description="Look for secrets in what becomes public.")
    parser.add_argument("--self-test", action="store_true")
    if parser.parse_args().self_test:
        problems = self_test()
        sys.stdout.write("\n".join(problems or ["self-test: all planted secrets found"]) + "\n")
        return 1 if problems else 0
    env_file = REPOSITORY / ".env"
    try:
        with tempfile.TemporaryDirectory() as name:
            covered = download_texts(Path(name))
            found = scan(REPOSITORY, Path(name), env_file)
    except RuntimeError as failure:
        sys.stderr.write(f"not everything was searched: {failure}\n")
        return 2
    commits = run("git", "rev-list", "--all", "--count").strip()
    env = f"{len(env_secrets(env_file))} secrets of .env" if env_file.exists() else "no .env here"
    sys.stdout.write(f"searched: {commits} commits, {covered}, {env}\n")
    sys.stdout.write("\n".join(found or ["nothing found"]) + "\n")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
