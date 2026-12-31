"""Runs the same pipeline in Airflow and in vetflow. A pipeline is a folder with what it
does in steps.py, how each system runs it in in_airflow.py and in_vetflow.py, and what
to measure in measure.py. The flow is named after the folder."""

import argparse
import json
import shutil
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

import compare as systems
import resources

PATIENCE = 900


class System:
    """One of the two, up and with the flow known."""

    def __init__(self, name: str, pipeline: Path, database: int) -> None:
        self.name = name
        self.pipeline = pipeline
        self.flow = pipeline.name
        store = systems.STATE / f"{self.flow}-runs.db"
        address = f"{systems.POSTGRES}/airflow" if name == "airflow" else str(store)
        self.env = systems.environment(name, address)
        self.bin = systems.WORK / name / "bin"
        self.database = resources.group_of(database) if name == "airflow" else None
        if name == "airflow":
            dags = Path(self.env["AIRFLOW_HOME"]) / "dags"
            dags.mkdir(parents=True)
            shutil.copy(pipeline / "in_airflow.py", dags)
            shutil.copy(pipeline / "steps.py", dags)

    def command(self, *args: str | Path) -> str:
        done = subprocess.run(
            args, env=self.env, check=True, stdout=subprocess.PIPE, text=True
        )
        return done.stdout

    def start(self) -> None:
        if self.name == "airflow":
            command: list[str | Path] = [self.bin / "airflow", "standalone"]
        else:
            command = [self.bin / "python", self.pipeline / "in_vetflow.py"]
        log = (systems.STATE / f"{self.name}.log").open("a")
        self.process = subprocess.Popen(
            systems.apart(command),
            env=self.env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
        while not self.is_ready():
            assert self.process.poll() is None, f"{self.name} stopped, see its log"
            time.sleep(0.2)
        self.group = resources.group_of(self.process.pid)

    def is_ready(self) -> bool:
        if self.name == "vetflow":
            flows = subprocess.run(
                [self.bin / "vetflow", "--store", self.env["STORE"], "flows"],
                env=self.env,
                capture_output=True,
                text=True,
            )
            return self.flow in flows.stdout
        port = systems.AIRFLOW_PORT
        if not systems.answers(f"http://127.0.0.1:{port}/api/v2/monitor/health"):
            return False
        known = self.sql(f"SELECT count(*) FROM dag WHERE dag_id = '{self.flow}'")
        return known == "1"

    def sql(self, query: str) -> str:
        ask = ["docker", "exec", systems.DATABASE, "psql", "-U", "postgres"]
        return self.command(*ask, "airflow", "-Atc", query).strip()

    def kill(self) -> None:
        """All of its processes at once, as when the machine loses power."""
        (self.group / "cgroup.kill").write_text("1")
        self.process.wait()

    def ask_for(self, folder: Path, day: str) -> str:
        params = json.dumps({"folder": str(folder), "day": day})
        if self.name == "airflow":
            run = f"run-{day}-{time.time_ns()}"
            trigger = [self.bin / "airflow", "dags", "trigger", self.flow]
            self.command(*systems.apart([*trigger, "--run-id", run, "--conf", params]))
            return run
        vetflow = [self.bin / "vetflow", "--store", self.env["STORE"], "--json"]
        asked = ["run", self.flow, "--alongside", "--params", params]
        told = self.command(*vetflow, *asked)
        return str(json.loads(told)["id"])

    def state(self, run: str) -> tuple[str, float]:
        """How it is and how many seconds it took, as the system itself says."""
        if self.name == "airflow":
            answer = self.sql(
                "SELECT state,"
                " extract(epoch FROM coalesce(end_date, now()) - queued_at)"
                f" FROM dag_run WHERE run_id = '{run}'"
            )
            state, seconds = answer.split("|")
            return {"success": "succeeded"}.get(state, state), float(seconds)
        vetflow = [self.bin / "vetflow", "--store", self.env["STORE"], "--json"]
        shown = json.loads(self.command(*vetflow, "show", run))["run"]
        return shown["state"], shown["duration_ms"] / 1000

    def is_waiting(self, run: str) -> bool:
        """Whether a task of the run waits for something, and nothing runs."""
        if self.name == "airflow":
            states = self.sql(
                "SELECT count(*) FILTER (WHERE state = 'deferred'),"
                " count(*) FILTER (WHERE state = 'running')"
                f" FROM task_instance WHERE run_id = '{run}'"
            )
            return states == "1|0"
        vetflow = [self.bin / "vetflow", "--store", self.env["STORE"], "--json"]
        tasks = json.loads(self.command(*vetflow, "show", run))["tasks"]
        return any(task["state"] == "waiting" for task in tasks)

    def wait(self, run: str) -> tuple[str, float]:
        for _ in range(PATIENCE * 5):
            state, seconds = self.state(run)
            if state in {"succeeded", "failed"}:
                return state, seconds
            time.sleep(0.2)
        raise TimeoutError(f"{run} never ended")

    def groups(self) -> list[Path]:
        return [group for group in [self.group, self.database] if group]

    def cpu(self) -> float:
        """The seconds of processor used since it started."""
        return (
            sum(resources.field(g, "cpu.stat", "usage_usec") for g in self.groups())
            / 1e6
        )

    def memory(self) -> float:
        kinds = ["anon", "shmem"]
        fields = [
            resources.field(g, "memory.stat", kind)
            for g in self.groups()
            for kind in kinds
        ]
        return sum(fields) / 1e6

    @contextmanager
    def highest_memory(self) -> Iterator[list[float]]:
        seen = [self.memory()]
        over = threading.Event()

        def look() -> None:
            while not over.wait(0.05):
                seen[0] = max(seen[0], self.memory())

        thread = threading.Thread(target=look)
        thread.start()
        try:
            yield seen
        finally:
            over.set()
            thread.join()


def results(pipeline: Path, measure: Callable[[System], dict]) -> dict[str, dict]:
    """What ``measure`` finds in each of the systems that the command line asks for."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--wheel", help="a vetflow that is not on PyPI")
    parser.add_argument("systems", nargs="*", default=["vetflow", "airflow"])
    asked = parser.parse_args()
    found = {}
    for name in asked.systems:
        shutil.rmtree(systems.STATE, ignore_errors=True)
        systems.STATE.mkdir(parents=True)
        systems.install(name, asked.wheel)
        with systems.postgres() as database:
            system = System(name, pipeline, database)
            system.start()
            try:
                found[name] = measure(system)
            finally:
                system.kill()
    return found
