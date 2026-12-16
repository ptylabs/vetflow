"""The ``vetflow`` command that comes with the Python package."""

import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

import vetflow as vf


def vetflow(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "vetflow", *args],
        capture_output=True,
        text=True,
        timeout=30,
    )


@vf.task
def greet(name: str) -> str:
    return f"hello {name}"


def test_lists_and_shows_the_runs_of_a_python_flow(tmp_path: Path) -> None:
    store = tmp_path / "runs.db"
    report = vf.run(vf.Flow("greet", [greet]), store=store, name="ana")

    runs = vetflow("--store", str(store), "--json", "runs")
    assert runs.returncode == 0, runs.stderr
    assert [r["id"] for r in json.loads(runs.stdout)] == [report.run_id]

    task = vetflow("--store", str(store), "task", f"{report.run_id[:10]}/greet")
    assert task.returncode == 0, task.stderr
    assert '"hello ana"' in task.stdout


def test_exit_codes_match_the_rust_binary(tmp_path: Path) -> None:
    assert vetflow("--version").stdout.strip() == f"vetflow {vf.__version__}"
    assert vetflow("--help").returncode == 0
    assert vetflow("no-such-command").returncode == 2
    missing = vetflow("--store", str(tmp_path / "missing.db"), "runs")
    assert missing.returncode == 1
    assert "store not found" in missing.stderr


@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT")
def test_ctrl_c_stops_the_supervisor(tmp_path: Path) -> None:
    with subprocess.Popen(
        [
            sys.executable,
            "-m",
            "vetflow",
            "--store",
            str(tmp_path / "s.db"),
            "supervise",
        ],
        stderr=subprocess.PIPE,
        text=True,
    ) as supervisor:
        assert supervisor.stderr is not None
        assert "supervising" in supervisor.stderr.readline()
        supervisor.send_signal(signal.SIGINT)
        assert supervisor.wait(timeout=5) != 0


@pytest.mark.skipif(sys.platform != "linux", reason="checks the systemd unit")
def test_the_service_starts_the_supervisor_through_python(tmp_path: Path) -> None:
    out = subprocess.run(
        [sys.executable, "-m", "vetflow", "service", "install", "--dry-run"],
        env={**os.environ, "XDG_CONFIG_HOME": str(tmp_path)},
        capture_output=True,
        text=True,
        check=True,
    )
    expected = f'ExecStart="{sys.executable}" "-m" "vetflow" "supervise"'
    assert expected in out.stdout
