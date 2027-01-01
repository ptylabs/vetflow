"""What the pipeline does in Python, the same for whoever runs it. Each function can run
twice without leaving anything twice."""

import csv
import gzip
import os
import random
import sqlite3
from collections import Counter
from contextlib import closing
from pathlib import Path

TRIPS = 30_000
FOLDER = Path(os.environ.get("FOLDER", "."))


def make_trips(path: Path, trips: int = TRIPS) -> None:
    """The file of a month, always the same. One trip in ten has no distance."""
    rng = random.Random(path.name)
    with gzip.open(path, "wt", newline="", compresslevel=1) as file:
        lines = csv.writer(file)
        lines.writerow(["zone", "meters", "cents"])
        for n in range(trips):
            meters = 0 if n % 10 == 0 else rng.randint(300, 30_000)
            lines.writerow(
                [f"zone {rng.randrange(200)}", meters, rng.randint(300, 9000)]
            )


def summarize(month: str) -> dict[str, int]:
    """The cents of each zone, without the trips that went nowhere."""
    cents: Counter[str] = Counter()
    with gzip.open(FOLDER / f"{month}.csv.gz", "rt", newline="") as file:
        for trip in csv.DictReader(file):
            if trip["meters"] != "0":
                cents[trip["zone"]] += int(trip["cents"])
    return dict(cents)


def database() -> sqlite3.Connection:
    db = sqlite3.connect(FOLDER / "trips.db", timeout=60)
    db.execute("CREATE TABLE IF NOT EXISTS months (month, zone, cents INT)")
    return db


def load(month: str, cents: dict[str, int]) -> None:
    with closing(database()) as db, db:
        db.execute("DELETE FROM months WHERE month = ?", [month])
        rows = [(month, zone, total) for zone, total in sorted(cents.items())]
        db.executemany("INSERT INTO months VALUES (?, ?, ?)", rows)


def rank() -> None:
    """The ten zones that made most, over all the months there are."""
    with closing(database()) as db, db:
        db.execute("DROP TABLE IF EXISTS ranking")
        db.execute(
            "CREATE TABLE ranking AS SELECT zone, sum(cents) AS cents FROM months"
            " GROUP BY zone ORDER BY cents DESC, zone LIMIT 10"
        )
