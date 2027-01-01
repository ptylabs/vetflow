"""Runs in Airflow and in vetflow a monthly pipeline of commands and functions, and
another that goes after it. It loads two years of the past at once, first with the file
of a month missing, and two more years while everything is killed halfway.

    python3 benchmarks/trips/measure.py [--wheel vetflow.whl] [airflow | vetflow]

It needs what benchmarks/compare.py needs, and takes about fifteen minutes, a third of
them waiting for Airflow to notice the crash.
"""

import functools
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from contextlib import closing
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import compare as systems  # noqa: E402
import pipelines  # noqa: E402
import steps  # noqa: E402

PORT = 18090
AT_ONCE = "3"
MISSING = "2024-07"


class Quiet(SimpleHTTPRequestHandler):
    def log_message(self, *args: object) -> None:
        pass


def months_of(*years: int) -> list[str]:
    return [f"{year}-{month:02}" for year in years for month in range(1, 13)]


def backfill(system: pipelines.System, first: int, last: int) -> subprocess.Popen:
    """Asks for the months of these years that have no run that succeeded."""
    command: list[str | Path] = [system.bin / system.name]
    if system.name == "airflow":
        command += ["backfill", "create", "--dag-id", "trips"]
        command += ["--from-date", f"{first}-01-01", "--to-date", f"{last}-12-01"]
        command += ["--max-active-runs", AT_ONCE, "--reprocess-behavior", "failed"]
    else:
        command += ["--store", system.env["STORE"], "backfill", "trips"]
        command += ["--from", f"{first}-01-01", "--to", f"{last}-12-31"]
        command += ["--every", "1mo", "--parallel", AT_ONCE]
    log = (systems.STATE / "backfill.log").open("a")
    return subprocess.Popen(
        systems.apart(command), env=system.env, stdout=log, stderr=log
    )


def runs(system: pipelines.System) -> dict[str, int]:
    """How many runs of the monthly pipeline are in each state."""
    if system.name == "airflow":
        states = system.sql("SELECT state FROM dag_run WHERE dag_id = 'trips'").split()
        names = {"success": "succeeded"}
        states = [names.get(state, state) for state in states]
    else:
        vetflow = [system.bin / "vetflow", "--store", system.env["STORE"], "--json"]
        listed = system.command(*vetflow, "runs", "--flow", "trips", "--limit", "999")
        states = [run["state"] for run in json.loads(listed)]
    return {state: states.count(state) for state in sorted(set(states))}


def has_no_backfill(system: pipelines.System) -> bool:
    """Airflow takes one at a time, and notices some time later that one has ended."""
    going = "SELECT count(*) FROM backfill WHERE completed_at IS NULL"
    return system.name == "vetflow" or system.sql(going) == "0"


def rows(query: str) -> list[tuple]:
    path = steps.FOLDER / "trips.db"
    if not path.exists():
        return []
    with closing(sqlite3.connect(path, timeout=60)) as db:
        try:
            return db.execute(query).fetchall()
        except sqlite3.OperationalError:
            return []  # The table is not there yet.


def loaded() -> list[str]:
    return [month for (month,) in rows("SELECT DISTINCT month FROM months ORDER BY 1")]


def is_ranked() -> bool:
    """Whether the ranking has all the months that are loaded."""
    right = (
        "SELECT zone, sum(cents) FROM months GROUP BY zone ORDER BY 2 DESC, 1 LIMIT 10"
    )
    return bool(loaded()) and rows("SELECT * FROM ranking") == rows(right)


def until(ready: Callable[[], bool]) -> float:
    """Waits for it and says how many seconds it took."""
    start = time.monotonic()
    while not ready():
        assert time.monotonic() - start < pipelines.PATIENCE, "it never ended"
        time.sleep(0.1)
    return time.monotonic() - start


def measure(system: pipelines.System) -> dict:
    (steps.FOLDER / "trips.db").unlink(missing_ok=True)
    result: dict = {}
    good = [month for month in months_of(2024, 2025) if month != MISSING]
    (SOURCE / f"{MISSING}.csv.gz").rename(SOURCE / "late")
    with system.highest_memory() as highest:
        start = time.monotonic()
        backfill(system, 2024, 2025)
        until(lambda: loaded() == good and is_ranked())
        result["seconds for 23 months and their ranking"] = time.monotonic() - start
    result["highest memory, MB"] = highest[0]
    until(lambda: runs(system) == {"failed": 1, "succeeded": 23})

    (SOURCE / "late").rename(SOURCE / f"{MISSING}.csv.gz")
    until(lambda: has_no_backfill(system))
    start = time.monotonic()
    backfill(system, 2024, 2025)
    until(lambda: loaded() == months_of(2024, 2025) and is_ranked())
    result["seconds for the month that failed"] = time.monotonic() - start
    until(lambda: runs(system).get("succeeded") == 24)
    result["runs"] = runs(system)

    until(lambda: has_no_backfill(system))
    asked = backfill(system, 2022, 2023)
    until(lambda: len(loaded()) >= 24 + 6)
    system.kill()
    killed = time.monotonic()
    system.start()
    until(lambda: loaded() == months_of(2022, 2023, 2024, 2025) and is_ranked())
    result["seconds from a crash until the rest is loaded"] = time.monotonic() - killed
    asked.wait()
    until(lambda: runs(system).get("succeeded") == 48)
    result["runs after the crash"] = runs(system)
    result["left behind"] = [path.name for path in steps.FOLDER.glob("*.gz")]
    result["ranking"] = rows("SELECT * FROM ranking")
    return result


def main() -> None:
    for month in months_of(2022, 2023, 2024, 2025):
        steps.make_trips(SOURCE / f"{month}.csv.gz")
    handler = functools.partial(Quiet, directory=str(SOURCE))
    server = ThreadingHTTPServer(("127.0.0.1", PORT), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    results = pipelines.results(HERE, measure)
    rankings = [result.pop("ranking") for result in results.values()]
    print(json.dumps(results, indent=1))
    same = all(one == rankings[0] for one in rankings)
    print("zones ranked", len(rankings[0]), "equal in every system", same)


if __name__ == "__main__":
    # Outside the state, which is emptied before each system.
    steps.FOLDER = systems.WORK / "trips"
    SOURCE = systems.WORK / "trips-source"
    for folder in [steps.FOLDER, SOURCE]:
        folder.mkdir(parents=True, exist_ok=True)
    os.environ["FOLDER"] = str(steps.FOLDER)
    os.environ["SOURCE"] = f"http://127.0.0.1:{PORT}"
    main()
