"""``async def`` tasks, which share one event loop instead of a thread each."""

import asyncio
import signal
import sqlite3
import subprocess
import sys
import textwrap
import threading
import time
from contextlib import closing
from pathlib import Path

import pytest

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


def reasons(store: Path, task: str) -> list[str]:
    with closing(sqlite3.connect(store)) as conn:
        rows = conn.execute(
            "SELECT reason FROM transitions WHERE task = ? AND reason IS NOT NULL",
            (task,),
        ).fetchall()
    return [reason for (reason,) in rows]


def test_async_tasks_wait_together_and_mix_with_plain_ones(store: Path) -> None:
    # When each wait starts and ends. A slow machine stretches the whole run,
    # but if the waits share the loop they still overlap.
    spans: list[tuple[float, float]] = []

    def waiting(n: int) -> vf.Task:
        async def body() -> int:
            started = time.monotonic()
            await asyncio.sleep(1)
            spans.append((started, time.monotonic()))
            return n

        return vf.Task(body, name=f"wait_{n}")

    tasks = [waiting(n) for n in range(10)]

    @vf.task(depends_on=tasks)
    def done() -> str:
        return "plain"

    report = vf.run(vf.Flow("many", [*tasks, done], max_parallel=10), store=store)
    assert report.state == "succeeded"
    assert report.outputs["wait_7"] == 7
    assert report.outputs["done"] == "plain"
    last_start = max(start for start, _ in spans)
    first_end = min(end for _, end in spans)
    assert last_start < first_end, "the ten waits did not all wait at the same time"


def test_inputs_outputs_and_retries_work_as_for_plain_tasks(store: Path) -> None:
    attempts = []

    @vf.task
    def numbers() -> list[int]:
        return [1, 2, 3]

    @vf.task(retries=1, retry_delay=0)
    async def total(numbers: list[int]) -> int:
        attempts.append(1)
        if len(attempts) == 1:
            raise ConnectionError("try again")
        return sum(numbers)

    report = vf.run(vf.Flow("inputs", [numbers, total]), store=store)
    assert report.outputs["total"] == 6
    assert len(attempts) == 2


def test_an_exception_fails_the_task_with_its_message(store: Path) -> None:
    @vf.task
    async def broken() -> None:
        raise ValueError("bad row 7")

    report = vf.run(vf.Flow("broken", [broken]), store=store)
    assert report.tasks == {"broken": "failed"}
    assert "ValueError: bad row 7" in reasons(store, "broken")


def test_a_timeout_cancels_the_coroutine(store: Path) -> None:
    cancelled = threading.Event()
    finished = threading.Event()

    @vf.task(timeout=0.3)
    async def slow() -> None:
        try:
            await asyncio.sleep(3)
            finished.set()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    report = vf.run(vf.Flow("slow", [slow]), store=store)
    assert report.tasks == {"slow": "failed"}
    assert reasons(store, "slow") == ["timed out after 300ms"]
    assert cancelled.wait(timeout=2), "the coroutine was not cancelled"
    assert not finished.is_set()


@pytest.mark.skipif(sys.platform == "win32", reason="sends signals")
def test_ctrl_c_stops_a_waiting_async_task(tmp_path: Path, store: Path) -> None:
    script = tmp_path / "flow.py"
    script.write_text(
        textwrap.dedent(
            """
            import asyncio, sys
            import vetflow as vf

            @vf.task
            async def wait() -> None:
                print("waiting", flush=True)
                await asyncio.sleep(60)

            vf.run(vf.Flow("wait", [wait]), store=sys.argv[1])
            """
        )
    )
    child = subprocess.Popen(
        [sys.executable, str(script), str(store)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert child.stdout is not None
    assert child.stdout.readline().strip() == "waiting"
    child.send_signal(signal.SIGINT)
    _, stderr = child.communicate(timeout=10)
    assert "KeyboardInterrupt" in stderr
