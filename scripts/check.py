"""Runs every check a change has to pass, the same way locally and in CI.

    python3 scripts/check.py [group] ...

The groups are the keys of `CHECKS`, and they run one after the other until a
command fails. With no group it runs them all, several at the same time as
`LANES` says, and prints what each lane wrote once it ends. CI runs one group
per job, and the pre-push hook in .githooks runs them all, so a push that would
fail CI never leaves the machine.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Lowest line coverage the tests may reach. Raise them as coverage grows,
# never lower them. vetflow-py is left out of the Rust figure because only the
# Python tests run it.
RUST_COVERAGE = 85
PYTHON_COVERAGE = 95

# Master keys of the stores the tests make go in files next to them, never in
# the OS keyring of the machine running the checks.
TEST_ENV = {**os.environ, "VETFLOW_KEYRING": "off"}

CHECKS = {
    "rust": [
        ["cargo", "fmt", "--all", "--check"],
        [
            "cargo",
            "clippy",
            "--workspace",
            "--all-targets",
            "--locked",
            "--features",
            "vetflow-core/postgres,vetflow-core/schema,vetflow-core/telemetry,vetflow-core/wasm",
            "--",
            "-D",
            "warnings",
        ],
        # The engine also builds without the OS keyring, keeping its master key
        # in a file.
        [
            "cargo",
            "clippy",
            "-p",
            "vetflow-core",
            "--all-targets",
            "--locked",
            "--no-default-features",
            "--",
            "-D",
            "warnings",
        ],
        [
            "cargo",
            "test",
            "-p",
            "vetflow-core",
            "--lib",
            "--locked",
            "--no-default-features",
            "secret",
        ],
        # Objects left by earlier builds make the same code count twice, once
        # uncovered, so coverage always starts from a clean workspace.
        ["cargo", "llvm-cov", "clean", "--workspace"],
        [
            "cargo",
            "llvm-cov",
            "--workspace",
            "--exclude",
            "vetflow-py",
            "--features",
            "vetflow-core/postgres,vetflow-core/schema,vetflow-core/telemetry,vetflow-core/wasm",
            "--locked",
            # Tests kill processes at any moment, even while one writes its
            # coverage, so a damaged profile is left out instead of failing.
            "--failure-mode",
            "all",
            "--fail-under-lines",
            str(RUST_COVERAGE),
        ],
        ["cargo", "test", "--workspace", "--locked", "--doc"],
    ],
    "deny": [
        ["cargo", "deny", "--locked", "--all-features", "check"],
    ],
    "python": [
        ["uv", "sync", "--locked"],
        ["uv", "run", "--locked", "ruff", "check"],
        ["uv", "run", "--locked", "ruff", "format", "--check"],
        ["uv", "run", "--locked", "mypy"],
        # The hints of the Rust module are written by hand.
        ["uv", "run", "--locked", "python", "-m", "mypy.stubtest", "vetflow._core"],
        [
            "uv",
            "run",
            "--locked",
            "pytest",
            # Four files at the same time, since many tests only wait.
            *("--numprocesses=4", "--dist=loadfile"),
            "--cov",
            f"--cov-fail-under={PYTHON_COVERAGE}",
        ],
    ],
    "postgres": [
        [sys.executable, "scripts/check_postgres.py"],
    ],
    "installed": [
        [sys.executable, "scripts/check_installed.py"],
    ],
    "spec": [
        [sys.executable, "scripts/check_spec.py"],
    ],
    "semver": [
        [sys.executable, "scripts/check_semver.py"],
    ],
    "docs": [
        ["uvx", "typos@1.53.0"],
        ["npx", "--yes", "markdownlint-cli2@0.24.2", "**/*.md"],
        ["mdbook", "build"],
    ],
}


# What runs at the same time when everything runs. The Python tests and those of the
# installed package use the same port, so they go one after the other.
LANES = [
    ["rust"],
    ["python", "installed"],
    ["postgres"],
    ["docs", "deny", "semver", "spec"],
]


def run_everything() -> None:
    """Runs every lane to its end, also when another one has failed."""
    in_lanes = sorted(group for lane in LANES for group in lane)
    assert in_lanes == sorted(CHECKS), "each group goes in one lane"
    started = time.monotonic()
    failed = []
    with tempfile.TemporaryDirectory(prefix="vetflow-check-") as folder:
        running = {}
        for lane in LANES:
            log = Path(folder) / lane[0]
            with log.open("w") as output:
                running[log] = subprocess.Popen(
                    [sys.executable, __file__, *lane],
                    stdout=output,
                    stderr=subprocess.STDOUT,
                )
        while running:
            ended = [log for log, lane in running.items() if lane.poll() is not None]
            for log in ended:
                code = running.pop(log).returncode
                took = time.monotonic() - started
                print(log.read_text(), end="")
                print(f"== {log.name} ended with {code} after {took:.0f} s", flush=True)
                if code != 0:
                    failed.append(log.name)
            time.sleep(0.2)
    if failed:
        sys.exit(f"check.py: failed in {', '.join(failed)}")


def run(command: list[str]) -> None:
    if shutil.which(command[0]) is None:
        sys.exit(f"check.py: {command[0]} is not installed, see CONTRIBUTING.md")
    print(f"$ {' '.join(command)}", flush=True)
    result = subprocess.run(command, cwd=ROOT, env=TEST_ENV)
    if result.returncode != 0:
        sys.exit(result.returncode)


def main() -> None:
    groups = sys.argv[1:]
    if not groups:
        return run_everything()
    unknown = [group for group in groups if group not in CHECKS]
    if unknown:
        names = " | ".join(CHECKS)
        sys.exit(f"check.py: unknown group {unknown[0]}, use one of {names}")
    for group in groups:
        for command in CHECKS[group]:
            run(command)


if __name__ == "__main__":
    main()
