"""What the pipeline does, the same for whoever runs it. Each function gets the folder
and the day, and can run twice without leaving anything twice."""

import csv
import random
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from pathlib import Path

INVOICES = 20_000


def invoices_of(folder: str | Path, day: str) -> Path:
    return Path(folder) / f"{day}.csv"


def make_invoices(path: Path, invoices: int = INVOICES) -> None:
    """The file of a day, always the same. One line in ten has no customer."""
    rng = random.Random(path.stem)
    with path.open("w", newline="") as file:
        lines = csv.writer(file)
        lines.writerow(["invoice", "product", "units", "cents", "customer", "country"])
        for n in range(invoices):
            customer = "" if n % 10 == 0 else rng.randrange(1_000)
            sale = [rng.randrange(500), rng.randint(1, 5), rng.randint(100, 900)]
            lines.writerow([n, *sale, customer, f"country {rng.randrange(30)}"])


@contextmanager
def database(folder: str) -> Iterator[sqlite3.Connection]:
    db = sqlite3.connect(Path(folder) / "invoices.db", timeout=60)
    try:
        with db:
            yield db
    finally:
        db.close()


def is_monday(day: str) -> bool:
    return date.fromisoformat(day).weekday() == 0


def transform(folder: str, day: str) -> str:
    """Leaves what the database needs in another file, without the lines that have no
    customer."""
    path = invoices_of(folder, day)
    changed = path.with_suffix(".transformed")
    with path.open(newline="") as file, changed.open("w", newline="") as output:
        lines = csv.writer(output)
        for row in csv.DictReader(file):
            if row["customer"]:
                cents = int(row["units"]) * int(row["cents"])
                lines.writerow([day, row["customer"], row["country"], cents])
    return str(changed)


def load(folder: str, day: str, transformed: str) -> int:
    with open(transformed, newline="") as file:
        rows = list(csv.reader(file))
    with database(folder) as db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS invoices (day, customer, country, cents INT)"
        )
        db.execute("DELETE FROM invoices WHERE day = ?", [day])
        db.executemany("INSERT INTO invoices VALUES (?, ?, ?, ?)", rows)
    return len(rows)


def weekly_report(folder: str, day: str) -> int:
    """The sales by country of the seven days before a Monday, and that Monday."""
    with database(folder) as db:
        db.execute("CREATE TABLE IF NOT EXISTS report (monday, country, cents)")
        db.execute("DELETE FROM report WHERE monday = ?", [day])
        return db.execute(
            "INSERT INTO report SELECT ?, country, sum(cents) FROM invoices"
            " WHERE day BETWEEN date(?, '-7 days') AND ? GROUP BY country",
            [day, day, day],
        ).rowcount


def tell(folder: str, team: str, text: str) -> None:
    """In place of a message to the chat of the team."""
    with (Path(folder) / f"{team}.txt").open("a") as chat:
        chat.write(f"{text}\n")
