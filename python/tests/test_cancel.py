"""A plain function that looks at ``ctx.cancelled`` to leave early."""

import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

import vetflow as vf


def wait_until_cancelled(ctx: vf.Context) -> bool:
    limit = time.monotonic() + 20
    while not ctx.cancelled and time.monotonic() < limit:
        time.sleep(0.005)
    return ctx.cancelled


@pytest.mark.parametrize("ends", ["timeout", "person"])
def test_a_long_function_hears_that_nobody_waits(tmp_path: Path, ends: str) -> None:
    store = tmp_path / "runs.db"
    heard: list[bool] = []
    left = threading.Event()

    @vf.task(timeout=0.2 if ends == "timeout" else None)
    def long(ctx: vf.Context) -> None:
        heard.append(ctx.cancelled)
        if ends == "person":
            cancel = [sys.executable, "-m", "vetflow", "--store", str(store)]
            subprocess.run([*cancel, "cancel", f"{ctx.run_id}/long"], check=True)
        heard.append(wait_until_cancelled(ctx))
        left.set()

    report = vf.run(vf.Flow("long", [long]), store=store)
    expected = {"timeout": "failed", "person": "cancelled"}
    assert report.tasks == {"long": expected[ends]}
    assert left.wait(timeout=30)
    assert heard == [False, True]


def test_a_task_knows_its_run_its_name_and_its_attempt(tmp_path: Path) -> None:
    seen = []

    @vf.task
    def numbers() -> list[int]:
        return [4]

    @vf.task(retries=1, retry_delay=0)
    def double(n: int, ctx: vf.Context) -> int:
        seen.append((ctx.run_id, ctx.task, ctx.attempt))
        if ctx.attempt == 1:
            raise ConnectionError("try again")
        return n * 2

    flow = vf.Flow("knows", [numbers, double.map(over=numbers)])
    report = vf.run(flow, store=tmp_path / "runs.db")
    assert report.outputs["double"] == [8], report
    assert seen == [
        (report.run_id, "double[0]", 1),
        (report.run_id, "double[0]", 2),
    ]
