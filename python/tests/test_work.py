"""``vf.work``, with the two machines as two users of this one."""

import json
import os
import signal
import socket
import subprocess
import sys
import textwrap
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

import vetflow as vf

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="sends signals")

PROGRAM = """
import os, sys
from pathlib import Path
import vetflow as vf

HERE = os.environ["MACHINE"]

@vf.task
def data(rows: int) -> dict:
    return {"rows": rows, "at": HERE}

@vf.task(on="gpu", secrets={"key": vf.secret.env("GPU_KEY")})
def train(ctx: vf.Context, data: dict, key: vf.Secret) -> dict:
    vf.log("training with " + key.expose())
    calls = Path(os.environ["CALLS"])
    def ask(rows):
        calls.write_text(calls.read_text() + "call\\n" if calls.exists() else "call\\n")
        return 0.9
    score = ctx.step("ask", ask, request=data["rows"])
    if HERE == "slow":
        vf.log("half done")
        import time
        while not ctx.cancelled:
            time.sleep(0.01)
    return {"from": data["at"], "at": HERE, "score": score}

@vf.task
def report(train: dict) -> str:
    return f"{train['from']} {train['at']} {train['score']} {HERE}"

flow = vf.Flow("models", [data, train, report], project="work-test")
if sys.argv[1] == "serve":
    vf.serve([flow], store=sys.argv[2], workers=int(sys.argv[3]))
else:
    vf.work([flow], host="home", port=int(sys.argv[3]), takes="gpu")
"""


class Machine:
    """A user with keys of their own."""

    def __init__(self, folder: Path, name: str) -> None:
        self.name = name
        home = folder / name
        home.mkdir()
        self.env = {
            **os.environ,
            "HOME": str(home),
            "XDG_DATA_HOME": str(home),
            "MACHINE": name,
            "CALLS": str(folder / "calls"),
        }
        if name != "home":
            self.env["GPU_KEY"] = "sk-of-the-worker"

    def ask(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        command = [sys.executable, "-m", "vetflow", *arguments]
        return subprocess.run(command, env=self.env, capture_output=True, text=True)

    def vetflow(self, *arguments: str) -> str:
        done = self.ask(*arguments)
        assert done.returncode == 0, done.stderr
        return done.stdout

    def key(self) -> str:
        return str(json.loads(self.vetflow("--json", "remote"))["key"])


def wait_until(what: str, done: Callable[[], Any]) -> Any:
    for _ in range(600):
        if result := done():
            return result
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {what}")


@pytest.mark.parametrize("how", ["turned off", "taken out"])
def test_a_worker_that_stops_leaves_its_task_to_another(
    how: str, tmp_path: Path
) -> None:
    program = tmp_path / "program.py"
    program.write_text(textwrap.dedent(PROGRAM))
    store = str(tmp_path / "store.db")
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = str(free.getsockname()[1])
    home, slow, fast = (Machine(tmp_path, name) for name in ("home", "slow", "fast"))
    for worker in (slow, fast):
        home.vetflow("remote", "allow", worker.name, worker.key(), "--role", "worker")
        # Its own port is that of `vetflow remote serve`.
        worker.vetflow("remote", "add", "home", "127.0.0.1:1", home.key())

    started = []

    def start(machine: Machine, mode: str) -> subprocess.Popen[bytes]:
        command = [sys.executable, str(program), mode, store, port]
        with (tmp_path / f"{machine.name}.log").open("wb") as log:
            started.append(subprocess.Popen(command, env=machine.env, stderr=log))
        return started[-1]

    def log() -> str:
        # Empty until the daemon takes the run.
        command = ["--store", store, "logs", f"{run}/train"]
        return home.ask(*command).stdout

    def task_text() -> str:
        return home.vetflow("--store", store, "task", f"{run}/train")

    try:
        start(home, "serve")
        first = start(slow, "work")
        wait_until("the store", Path(store).exists)
        wait_until(
            "the flow to be served",
            lambda: "worker connected" in (tmp_path / "home.log").read_text(),
        )
        out = home.vetflow(
            "--store", store, "--json", "run", "models", "--param", "rows=3"
        )
        run = json.loads(out)["id"]
        wait_until("the first worker", lambda: "half done" in log())
        if how == "turned off":
            first.kill()
        else:
            home.vetflow("remote", "deny", "slow")
        wait_until("the daemon to miss it", lambda: "slow was lost" in task_text())
        second = start(fast, "work")

        def shown() -> Any:
            text = home.vetflow("--store", store, "--json", "show", run)
            shown = json.loads(text)
            return shown if shown["run"]["state"] != "running" else None

        ended = wait_until("the end", shown)
        assert ended["run"]["state"] == "succeeded"
        workers = {task["task"]: task["worker"] for task in ended["tasks"]}
        assert workers == {"data": None, "train": "fast", "report": None}
        text = home.vetflow("--store", store, "--json", "task", f"{run}/report")
        assert json.loads(text)["output"] == "home fast 0.9 home"
        assert (tmp_path / "calls").read_text() == "call\n"
        assert "training with [redacted]" in log()
        if how == "turned off":
            # What it may take changes while it is connected.
            allow = ("remote", "allow", "fast", fast.key(), "--role", "worker")
            home.vetflow(*allow, "--takes", "cpu")

            def takes_nothing() -> bool:
                text = home.vetflow("--store", store, "--json", "workers")
                workers = {worker["name"]: worker for worker in json.loads(text)}
                return workers["fast"]["takes"] == []

            wait_until("fast to have no work", takes_nothing)
        second.send_signal(signal.SIGTERM)
        assert second.wait(20) == 0
    finally:
        for process in started:
            process.kill()
            process.wait()


def test_what_work_and_serve_refuse() -> None:
    @vf.task(on="gpu")
    def train() -> None: ...

    flow = vf.Flow("models", [train])
    with pytest.raises(ValueError, match="slots must be at least 1"):
        vf.work([flow], host="home", takes="gpu", slots=0)
    with pytest.raises(RuntimeError, match="no machine is called `nobody`"):
        vf.work([flow], host="nobody", takes="gpu")
    with pytest.raises(ValueError, match="workers must be a port or an address"):
        vf.serve([flow], workers="everywhere")
