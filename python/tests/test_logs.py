"""``vf.log``: what a task writes is kept per attempt and shown by
``vetflow logs``."""

import asyncio
import json
import subprocess
import sys
from pathlib import Path

import pytest

import vetflow as vf


def logs(store: Path, target: str, *args: str) -> list[dict[str, object]]:
    shown = subprocess.run(
        [sys.executable, "-m", "vetflow", "--store", str(store), "--json"]
        + ["logs", target, *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return [json.loads(line) for line in shown.stdout.splitlines()]


def test_each_attempt_keeps_its_lines(tmp_path: Path) -> None:
    calls = []

    @vf.task(retries=1)
    def flaky() -> int:
        calls.append(1)
        vf.log(f"call {len(calls)}")
        if len(calls) == 1:
            raise ValueError("first call fails")
        return len(calls)

    @vf.task
    async def waits(flaky: int) -> int:
        vf.log("before the wait")
        await asyncio.sleep(0.01)
        vf.log("after the wait")
        return flaky

    store = tmp_path / "runs.db"
    report = vf.run(vf.Flow("logs", [flaky, waits]), store=store)
    report.raise_for_failure()

    lines = logs(store, f"{report.run_id}/flaky")
    assert [(e["attempt"], e["line"]) for e in lines] == [(1, "call 1"), (2, "call 2")]
    second = logs(store, f"{report.run_id}/flaky", "--attempt", "2")
    assert [e["line"] for e in second] == ["call 2"]
    lines = logs(store, f"{report.run_id}/waits")
    assert [e["line"] for e in lines] == ["before the wait", "after the wait"]


def test_outside_a_task_it_prints_to_stderr(capsys: pytest.CaptureFixture[str]) -> None:
    vf.log("no task here")
    assert capsys.readouterr().err == "no task here\n"
