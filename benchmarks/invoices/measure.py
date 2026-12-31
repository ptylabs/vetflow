"""Runs in Airflow and in vetflow a pipeline that waits for the file of each day, and
compares what waiting takes, how soon the work ends when twenty files arrive at once,
and what happens when a file never comes and when everything is killed meanwhile.

    python3 benchmarks/invoices/measure.py [--wheel vetflow.whl] [airflow | vetflow]

It needs what benchmarks/compare.py needs, and takes about twelve minutes.
"""

import json
import sqlite3
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

import compare as systems  # noqa: E402
import pipelines  # noqa: E402
import steps  # noqa: E402

DAYS = [str(date(2026, 12, 1) + timedelta(days=n)) for n in range(20)]
WAIT = 30


def arrive(folder: Path, days: list[str]) -> None:
    """Each file appears whole, as when its last byte has been copied."""
    made = [steps.invoices_of(folder, day).with_suffix(".part") for day in days]
    for path in made:
        steps.make_invoices(path)
    for path in made:
        path.rename(path.with_suffix(".csv"))


def rows(folder: Path, table: str) -> list[tuple]:
    with closing(sqlite3.connect(folder / "invoices.db")) as db:
        return sorted(db.execute(f"SELECT * FROM {table}"))


def start(system: pipelines.System, folder: Path, days: list[str]) -> list[str]:
    """A run for each day, all of them waiting for their file."""
    with ThreadPoolExecutor(4) as asking:
        runs = list(asking.map(lambda day: system.ask_for(folder, day), days))
    while not all(system.is_waiting(run) for run in runs):
        time.sleep(0.5)
    return runs


def measure(system: pipelines.System) -> dict:
    folder = systems.STATE / "folders" / system.name
    folder.mkdir(parents=True)
    result: dict = {}

    # One goes through first, so that both have loaded what they need.
    warm_up = systems.STATE / "folders" / "warm-up"
    warm_up.mkdir()
    arrive(warm_up, DAYS[:1])
    system.wait(system.ask_for(warm_up, DAYS[0]))
    time.sleep(5)
    result["memory at rest, MB"] = system.memory()

    runs = start(system, folder, DAYS)
    time.sleep(5)
    used = system.cpu()
    time.sleep(WAIT)
    result["processor while 20 wait, %"] = (system.cpu() - used) / WAIT * 100
    result["memory while 20 wait, MB"] = system.memory()

    with system.highest_memory() as highest:
        arrive(folder, DAYS)
        arrived = time.monotonic()
        states = [system.wait(run)[0] for run in runs]
        result["seconds until the 20 end"] = time.monotonic() - arrived
    result["highest memory, MB"] = highest[0]
    assert states == ["succeeded"] * 20
    result["invoices"] = rows(folder, "invoices")
    result["mondays"] = sorted({row[0] for row in rows(folder, "report")})

    result["after a crash"] = crash(system, folder)
    return result


def crash(system: pipelines.System, folder: Path) -> dict:
    """Kills everything while two runs wait. The file of one of them arrives before it
    is up again, and that of the other never does."""
    late, never = start(system, folder, ["2027-01-04", "2027-01-05"])
    system.kill()
    killed = time.monotonic()
    arrive(folder, ["2027-01-04"])
    system.start()
    late_state = system.wait(late)[0]
    ended = time.monotonic()
    never_state, waited = system.wait(never)
    return {
        "with its file": late_state,
        "seconds until it ends": ended - killed,
        "without its file": never_state,
        "seconds it waited": waited,
        "told": (folder / "operations.txt").read_text().splitlines(),
    }


def main() -> None:
    results = pipelines.results(HERE, measure)
    invoices = [result.pop("invoices") for result in results.values()]
    print(json.dumps(results, indent=1))
    same = all(one == invoices[0] for one in invoices)
    print("invoices", len(invoices[0]), "equal in every system", same)


if __name__ == "__main__":
    main()
