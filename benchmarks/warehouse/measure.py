"""Runs one pipeline in Airflow and in vetflow with the same files, and compares what
comes out, how long it takes, what it uses and what happens when everything is killed
halfway.

    python3 benchmarks/warehouse/measure.py [--wheel vetflow.whl] [airflow | vetflow]

It needs what benchmarks/compare.py needs, and takes about nine minutes, half of
them waiting for Airflow to notice the crash.
"""

import json
import sqlite3
import statistics
import sys
import time
from contextlib import closing
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import compare as systems  # noqa: E402
import pipelines  # noqa: E402
import steps  # noqa: E402

TIMES = 5


def sources(name: str) -> Path:
    folder = systems.STATE / "folders" / name
    folder.mkdir(parents=True)
    steps.make_sources(folder)
    return folder


def rows(folder: Path, table: str) -> list[tuple]:
    with closing(sqlite3.connect(folder / "warehouse.db")) as db:
        return db.execute(f"SELECT * FROM {table} ORDER BY 1, 2, 3").fetchall()


def measure(system: pipelines.System) -> dict:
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


def crash(system: pipelines.System) -> dict:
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
    results = pipelines.results(HERE, measure)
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
