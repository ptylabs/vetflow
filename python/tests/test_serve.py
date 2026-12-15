"""``vf.serve`` and ``Flow.schedule``, each in a child process so that it can
be stopped with a signal like a real service."""

import json
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

import vetflow as vf

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="sends signals")

FLOWS = textwrap.dedent(
    """
    import sys, time
    import vetflow as vf

    @vf.task
    def greet(name: str) -> str:
        return f"hello {name}"

    @vf.task
    def slow() -> str:
        if sys.argv[2] == "stall":
            print("slow started", flush=True)
            time.sleep(120)
        return "finally"

    every_second = vf.Flow("greet", [greet], project="serve-test")
    every_second.schedule("* * * * * *", params={"name": "ana"})
    once = vf.Flow("slow", [slow], project="serve-test")
    """
)


def start(script: Path, store: Path, mode: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, str(script), str(store), mode],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def runs(store: Path) -> list[dict[str, str]]:
    if not store.exists():
        return []
    out = subprocess.run(
        [sys.executable, "-m", "vetflow", "--store", str(store), "--json", "runs"],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(out.stdout)


def wait_for(condition, timeout: float) -> None:  # type: ignore[no-untyped-def]
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.2)


@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT])
def test_serve_runs_schedules_and_stops_on_a_signal(
    tmp_path: Path, stop: signal.Signals
) -> None:
    script = tmp_path / "flows.py"
    script.write_text(
        FLOWS + "vf.serve([every_second], store=sys.argv[1])\nprint('stopped')\n"
    )
    store = tmp_path / "runs.db"
    child = start(script, store, "quick")

    def greeted() -> bool:
        return any(
            r["flow"] == "greet" and r["state"] == "succeeded" for r in runs(store)
        )

    wait_for(greeted, timeout=20)
    child.send_signal(stop)
    stdout, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr
    assert stdout.strip() == "stopped"
    assert "schedule fired" in stderr
    assert "daemon stopping" in stderr


def test_the_next_serve_finishes_a_run_killed_halfway(tmp_path: Path) -> None:
    script = tmp_path / "flows.py"
    script.write_text(
        FLOWS
        + "if sys.argv[3:] == ['run']:\n"
        + "    vf.run(once, store=sys.argv[1])\n"
        + "else:\n"
        + "    vf.serve([once], store=sys.argv[1])\n"
    )
    store = tmp_path / "runs.db"
    killed = subprocess.Popen(
        [sys.executable, str(script), str(store), "stall", "run"],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert killed.stdout is not None
    assert killed.stdout.readline().strip() == "slow started"
    killed.kill()
    killed.wait()
    assert [r["state"] for r in runs(store)] == ["running"]

    # The killed process still holds the run until its lease of 30 seconds
    # runs out, then the serving process takes it over.
    serving = start(script, store, "quick")
    wait_for(lambda: runs(store)[0]["state"] == "succeeded", timeout=60)
    serving.send_signal(signal.SIGTERM)
    _, stderr = serving.communicate(timeout=20)
    assert serving.returncode == 0, stderr


def test_a_schedule_needs_the_run_parameters() -> None:
    @vf.task
    def greet(name: str) -> str:
        return name

    with pytest.raises(TypeError, match="name"):
        vf.Flow("greet", [greet]).schedule("0 3 * * *")


def test_an_invalid_cron_is_reported_when_serving(tmp_path: Path) -> None:
    @vf.task
    def nothing() -> None: ...

    flow = vf.Flow("bad", [nothing]).schedule("every day")
    with pytest.raises(ValueError, match="every day"):
        vf.serve([flow], store=tmp_path / "runs.db")
