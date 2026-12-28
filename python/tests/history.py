"""What the tests read about a finished run. The content of the store file is
encrypted, so they ask ``vetflow`` for it, as a user would."""

import json
import subprocess
import sys
from pathlib import Path
from typing import Any


def vetflow_json(store: Path, *args: str) -> Any:
    out = subprocess.run(
        [sys.executable, "-m", "vetflow", "--store", str(store), *args, "--json"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return json.loads(out)


def task(store: Path, run_id: str, name: str) -> dict[str, Any]:
    """What ``vetflow task`` shows: the task's history, verdicts and output."""
    return vetflow_json(store, "task", f"{run_id}/{name}")


def reasons(store: Path, run_id: str, name: str) -> list[str]:
    """Every reason in the history of a task, oldest first."""
    history = task(store, run_id, name)["history"]
    return [entry["reason"] for entry in history if entry["reason"] is not None]


def failure_reason(store: Path, run_id: str, name: str) -> str:
    """Why the task failed the last time."""
    history = task(store, run_id, name)["history"]
    failed = [entry["reason"] for entry in history if entry["state"] == "failed"]
    return failed[-1]


def verdicts(store: Path, run_id: str) -> list[dict[str, Any]]:
    """Every verdict of the run, in the order they were given."""
    return vetflow_json(store, "show", run_id)["verdicts"]


def logs(store: Path, target: str, *args: str) -> list[dict[str, object]]:
    """The lines of ``vetflow logs``, as it prints them with ``--json``."""
    shown = subprocess.run(
        [sys.executable, "-m", "vetflow", "--store", str(store), "--json"]
        + ["logs", target, *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return [json.loads(line) for line in shown.stdout.splitlines()]
