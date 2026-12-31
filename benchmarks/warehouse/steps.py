"""What the pipeline does, the same for whoever runs it. Each function gets the folder
and the day, and can run twice without leaving anything twice."""

import csv
import random
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

ORDERS = 200_000
SOURCES = {
    "orders": "id, store, product, units, paid",
    "stores": "id, city",
    "products": "id, category, price",
}


def make_sources(folder: Path, orders: int = ORDERS) -> None:
    """The files of a day, always the same. One order in a hundred has no units."""
    rng = random.Random(1)
    rows = {
        "stores": [(n, f"city {n % 7}") for n in range(50)],
        "products": [
            (n, f"category {n % 9}", rng.randint(100, 900)) for n in range(500)
        ],
        "orders": [
            (
                n,
                rng.randrange(50),
                rng.randrange(500),
                "" if n % 100 == 0 else rng.randint(1, 5),
                rng.choice(["yes", "no"]),
            )
            for n in range(orders)
        ],
    }
    for name, lines in rows.items():
        with (folder / f"{name}.csv").open("w", newline="") as file:
            csv.writer(file).writerows(lines)


@contextmanager
def warehouse(folder: str) -> Iterator[sqlite3.Connection]:
    db = sqlite3.connect(Path(folder) / "warehouse.db", timeout=60)
    try:
        with db:
            yield db
    finally:
        db.close()


def find(folder: str, source: str) -> str:
    path = Path(folder) / f"{source}.csv"
    if not path.is_file():
        raise FileNotFoundError(f"there is no {path.name}")
    return str(path)


def load_raw(folder: str, day: str, paths: list[str]) -> dict[str, int]:
    loaded = {}
    with warehouse(folder) as db:
        for path in paths:
            name = Path(path).stem
            columns = SOURCES[name]
            db.execute(f"CREATE TABLE IF NOT EXISTS raw_{name} (day, {columns})")
            db.execute(f"DELETE FROM raw_{name} WHERE day = ?", [day])
            with open(path, newline="") as file:
                rows = [(day, *row) for row in csv.reader(file)]
            marks = ", ".join("?" * len(rows[0]))
            db.executemany(f"INSERT INTO raw_{name} VALUES ({marks})", rows)
            loaded[name] = len(rows)
    return loaded


def clean(folder: str, day: str) -> dict[str, int]:
    """Orders without units go apart, and the rest get their types."""
    with warehouse(folder) as db:
        db.execute("CREATE TABLE IF NOT EXISTS refused (day, id)")
        db.execute("DELETE FROM refused WHERE day = ?", [day])
        db.execute(
            "INSERT INTO refused SELECT day, id FROM raw_orders"
            " WHERE day = ? AND units = ''",
            [day],
        )
        db.execute(
            "CREATE TABLE IF NOT EXISTS orders (day, store, product, units, paid)"
        )
        db.execute("DELETE FROM orders WHERE day = ?", [day])
        kept = db.execute(
            "INSERT INTO orders SELECT day, CAST(store AS INT), CAST(product AS INT),"
            " CAST(units AS INT), paid = 'yes' FROM raw_orders"
            " WHERE day = ? AND units <> ''",
            [day],
        ).rowcount
        (refused,) = db.execute(
            "SELECT count(*) FROM refused WHERE day = ?", [day]
        ).fetchone()
    return {"kept": kept, "refused": refused}


def sales_by_city(folder: str, day: str) -> int:
    with warehouse(folder) as db:
        db.execute("CREATE TABLE IF NOT EXISTS sales (day, city, category, cents)")
        db.execute("DELETE FROM sales WHERE day = ?", [day])
        return db.execute(
            "INSERT INTO sales SELECT o.day, s.city, p.category, sum(o.units * p.price)"
            " FROM orders o"
            " JOIN raw_stores s ON s.day = o.day AND CAST(s.id AS INT) = o.store"
            " JOIN raw_products p ON p.day = o.day AND CAST(p.id AS INT) = o.product"
            " WHERE o.day = ? AND o.paid GROUP BY o.day, s.city, p.category",
            [day],
        ).rowcount


def audit(folder: str, day: str, sales: int | None) -> str:
    """Notes how the day went, also when something before it failed."""
    state = "failed" if sales is None else "succeeded"
    with warehouse(folder) as db:
        db.execute("CREATE TABLE IF NOT EXISTS audit (day PRIMARY KEY, state, sales)")
        db.execute("INSERT OR REPLACE INTO audit VALUES (?, ?, ?)", [day, state, sales])
    return state
