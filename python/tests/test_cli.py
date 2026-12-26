"""The ``vetflow`` command that comes with the Python package."""

import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from http.cookiejar import CookieJar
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


def test_the_web_page_shows_the_runs_of_a_python_flow(tmp_path: Path) -> None:
    store = tmp_path / "runs.db"
    report = vf.run(vf.Flow("greet", [greet]), store=store, name="<ana>")

    command = [sys.executable, "-m", "vetflow", "--store", str(store)]
    with subprocess.Popen(
        [*command, "ui", "--port", "0"], stdout=subprocess.PIPE, text=True
    ) as page:
        try:
            assert page.stdout is not None
            address = page.stdout.readline().strip()
            assert "only this machine" in page.stdout.readline()
            # Like a browser, it keeps the cookie that has the key.
            cookies = urllib.request.HTTPCookieProcessor(CookieJar())
            browser = urllib.request.build_opener(cookies)
            with browser.open(address, timeout=10) as answer:
                assert f"/runs/{report.run_id}" in answer.read().decode()
                task = f"{answer.url}runs/{report.run_id}/greet"
            with browser.open(task, timeout=10) as answer:
                assert "hello &lt;ana&gt;" in answer.read().decode()
        finally:
            page.kill()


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


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux can limit a program")
def test_a_limited_command_of_a_manifest_starts_from_python(tmp_path: Path) -> None:
    flows, store = tmp_path / "flows", tmp_path / "runs.db"
    flows.mkdir()
    (tmp_path / "secret").write_text("hunter2")
    script = "cat ../secret; echo tried"
    (flows / "limited.toml").write_text(
        '[[schedule]]\ncron = "* * * * * *"\n\n'
        f'[[task]]\nname = "try"\ncmd = ["/bin/sh", "-c", "{script}"]\nallow = {{}}\n'
    )
    serve = subprocess.Popen(
        [sys.executable, "-m", "vetflow", "--store", str(store), "serve", str(flows)],
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 20
        runs: list[dict[str, str]] = []
        while not any(r["state"] in ("succeeded", "failed") for r in runs):
            assert time.monotonic() < deadline, "no run finished in time"
            time.sleep(0.2)
            listed = vetflow("--store", str(store), "--json", "runs")
            runs = json.loads(listed.stdout) if listed.returncode == 0 else []
    finally:
        serve.terminate()
        serve.wait(timeout=20)
    done = next(r for r in runs if r["state"] in ("succeeded", "failed"))
    logs = vetflow("--store", str(store), "logs", f"{done['id']}/try").stdout
    assert done["state"] == "succeeded", logs
    assert "tried" in logs
    assert "hunter2" not in logs
