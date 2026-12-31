"""Runs one pipeline in Airflow and in vetflow with the same files, and compares what
comes out, how long it takes, what it uses and what happens when everything is killed
halfway.

    python3 benchmarks/warehouse/measure.py [--wheel vetflow.whl] [airflow | vetflow]

It needs what benchmarks/compare.py needs, and takes about nine minutes, half of
them waiting for Airflow to notice the crash.
"""

import argparse
import json
import shutil
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import compare as systems  # noqa: E402
import resources  # noqa: E402
import steps  # noqa: E402

TIMES = 5
PATIENCE = 900


class System:
    """One of the two, up and with the flow known."""

    def __init__(self, name: str, database: int) -> None:
        self.name = name
        store = systems.STATE / "warehouse-runs.db"
        address = f"{systems.POSTGRES}/airflow" if name == "airflow" else str(store)
        self.env = systems.environment(name, address)
        self.bin = systems.WORK / name / "bin"
        self.database = resources.group_of(database) if name == "airflow" else None
        if name == "airflow":
            dags = Path(self.env["AIRFLOW_HOME"]) / "dags"
            dags.mkdir(parents=True)
            shutil.copy(HERE / "in_airflow.py", dags)
            shutil.copy(HERE / "steps.py", dags)

    def command(self, *args: str | Path) -> str:
        done = subprocess.run(
            args, env=self.env, check=True, stdout=subprocess.PIPE, text=True
        )
        return done.stdout

    def start(self) -> None:
        if self.name == "airflow":
            command: list[str | Path] = [self.bin / "airflow", "standalone"]
        else:
            command = [self.bin / "python", HERE / "in_vetflow.py"]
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
            return "warehouse" in flows.stdout
        port = systems.AIRFLOW_PORT
        if not systems.answers(f"http://127.0.0.1:{port}/api/v2/monitor/health"):
            return False
        return self.sql("SELECT count(*) FROM dag WHERE dag_id = 'warehouse'") == "1"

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
            trigger = [self.bin / "airflow", "dags", "trigger", "warehouse"]
            self.command(*systems.apart([*trigger, "--run-id", run, "--conf", params]))
            return run
        vetflow = [self.bin / "vetflow", "--store", self.env["STORE"], "--json"]
        told = self.command(*vetflow, "run", "warehouse", "--params", params)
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

    def wait(self, run: str) -> tuple[str, float]:
        for _ in range(PATIENCE * 5):
            state, seconds = self.state(run)
            if state in {"succeeded", "failed"}:
                return state, seconds
            time.sleep(0.2)
        raise TimeoutError(f"{run} never ended")

    def memory(self) -> float:
        groups = [group for group in [self.group, self.database] if group]
        kinds = ["anon", "shmem"]
        fields = [
            resources.field(g, "memory.stat", kind) for g in groups for kind in kinds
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


def sources(name: str) -> Path:
    folder = systems.STATE / "folders" / name
    folder.mkdir(parents=True)
    steps.make_sources(folder)
    return folder


def rows(folder: Path, table: str) -> list[tuple]:
    with closing(sqlite3.connect(folder / "warehouse.db")) as db:
        return db.execute(f"SELECT * FROM {table} ORDER BY 1, 2, 3").fetchall()


def measured(name: str) -> dict:
    with systems.postgres() as database:
        system = System(name, database)
        system.start()
        try:
            return measure(system)
        finally:
            system.kill()


def measure(system: System) -> dict:
    folder = sources(f"{system.name}-whole")
    system.wait(system.ask_for(folder, "2026-12-01"))
    time.sleep(5)
    result: dict = {"memory at rest, MB": system.memory()}
    seconds = []
    with system.highest_memory() as highest:
        for day in range(2, 2 + TIMES):
            time.sleep(1)
            state, took = system.wait(system.ask_for(folder, f"2026-12-{day:02}"))
            assert state == "succeeded"
            seconds.append(took)
    result["highest memory, MB"] = highest[0]
    result["seconds"] = statistics.median(seconds)
    result["sales"] = rows(folder, "sales")

    lacking = sources(f"{system.name}-lacking")
    (lacking / "stores.csv").unlink()
    result["without a file"] = system.wait(system.ask_for(lacking, "2026-12-01"))[0]
    result["its audit"] = rows(lacking, "audit")

    result["after a crash"] = crash(system)
    return result


def crash(system: System) -> dict:
    """Kills everything while the raw rows are loaded, and starts it again."""
    folder = sources(f"{system.name}-crash")
    run = system.ask_for(folder, "2026-12-01")
    while not (folder / "warehouse.db").exists():
        time.sleep(0.005)
    system.kill()
    killed = time.monotonic()
    system.start()
    up = time.monotonic()
    state, _ = system.wait(run)
    return {
        "state": state,
        "seconds until it is up": up - killed,
        "seconds until the run ends": time.monotonic() - killed,
        "sales": rows(folder, "sales"),
    }


def work_alone() -> float:
    """The seconds of the same steps one after another, with nobody in charge."""
    folder = sources("alone")
    seconds = []
    for day in [f"2026-12-{day:02}" for day in range(1, 2 + TIMES)]:
        start = time.perf_counter()
        paths = [steps.find(str(folder), name) for name in steps.SOURCES]
        steps.load_raw(str(folder), day, paths)
        steps.clean(str(folder), day)
        steps.audit(str(folder), day, steps.sales_by_city(str(folder), day))
        seconds.append(time.perf_counter() - start)
    return statistics.median(seconds[1:])


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--wheel", help="a vetflow that is not on PyPI")
    parser.add_argument("systems", nargs="*", default=["vetflow", "airflow"])
    asked = parser.parse_args()
    results = {}
    for name in asked.systems:
        shutil.rmtree(systems.STATE, ignore_errors=True)
        systems.STATE.mkdir(parents=True)
        systems.install(name, asked.wheel)
        results[name] = measured(name)
    sales = [result.pop("sales") for result in results.values()]
    crashed = [result["after a crash"].pop("sales") for result in results.values()]
    same = all(one == sales[0] for one in sales)
    day = [row for row in sales[0] if row[0] == "2026-12-01"]
    print(json.dumps(results, indent=1))
    print("seconds of the work alone", work_alone())
    print("rows of sales", len(sales[0]), "equal in every system", same)
    print("equal after the crash", all(one == day for one in crashed))


if __name__ == "__main__":
    main()
