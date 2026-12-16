"""A daily sales ETL, the complete example of the "Building an ETL" guide.

    uv run python examples/sales_etl.py 2026-12-01 [folder]

It reads one day of orders from a source that fails now and then, converts
every order to euros with that day's exchange rates, adds them up per product
and loads the totals into a SQLite database. Everything it writes goes to
``folder``, ``sales-etl`` by default, including its own vetflow store, so it
leaves the default store alone.

Run it twice for the same day. The second run finds the day's orders on
disk, takes the exchange rates from the cache, and loads the same rows again
without duplicating them.
"""

import json
import random
import sqlite3
import sys
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

import vetflow as vf

# The source. In a real pipeline these two functions would call an API.
# Here they make up a day of data, the same every time for the same day, and
# the second page of orders fails the first time it is asked for, as a busy
# API sometimes does, to show how retries help.


def fetch_orders_page(day: str, page: int, folder: Path) -> list[dict]:
    first_call = folder / f".asked-{day}-{page}"
    if page == 2 and not first_call.exists():
        first_call.touch()
        raise ConnectionError("503 Service Unavailable")
    rng = random.Random(f"{day}/{page}")
    if page > 2:
        return []
    return [
        {
            "id": f"{day}-{page}-{n}",
            "product": rng.choice(["tea", "coffee", "cocoa"]),
            "units": rng.randint(1, 5),
            "price": round(rng.uniform(2, 9), 2),
            "currency": rng.choice(["EUR", "USD", "GBP"]),
        }
        for n in range(50)
    ]


def fetch_rates(day: str) -> dict[str, float]:
    rng = random.Random(day)
    return {"EUR": 1.0, "USD": round(rng.uniform(0.9, 0.95), 4), "GBP": 1.17}


@dataclass
class Total:
    product: str
    units: int
    revenue_eur: float


@vf.task(retries=3)
def orders(day: str, folder: str) -> str:
    """Downloads every page of the day's orders into one file and returns its
    path. A day already on disk is not downloaded again, so the file itself
    works as the cache. It is written under a temporary name and renamed at
    the end, so a crash never leaves half a file under the final name."""
    raw = Path(folder) / "raw"
    raw.mkdir(parents=True, exist_ok=True)
    path = raw / f"orders-{day}.json"
    if path.exists():
        return str(path)
    rows = []
    page = 1
    while True:
        batch = fetch_orders_page(day, page, Path(folder))
        if not batch:
            break
        rows.extend(batch)
        page += 1
    partial = path.with_suffix(".partial")
    partial.write_text(json.dumps(rows))
    partial.replace(path)
    return str(path)


@vf.task(cache=True, retries=3)
def rates(day: str) -> dict[str, float]:
    return fetch_rates(day)


@vf.task
def totals(orders: str, rates: dict[str, float]) -> list[Total]:
    """Adds up the day's orders per product, in euros. It reads the file and
    returns only the totals, which are small enough to store."""
    by_product: dict[str, Total] = {}
    for order in json.loads(Path(orders).read_text()):
        total = by_product.setdefault(order["product"], Total(order["product"], 0, 0))
        total.units += order["units"]
        total.revenue_eur += order["units"] * order["price"] * rates[order["currency"]]
    return [
        Total(t.product, t.units, round(t.revenue_eur, 2))
        for t in sorted(by_product.values(), key=lambda t: t.product)
    ]


@vf.task(retries=2)
def load(totals: list[Total], day: str, folder: str) -> int:
    """Replaces the day's rows in the database in one transaction, so running
    it twice leaves the same rows as running it once."""
    with closing(sqlite3.connect(Path(folder) / "sales.db")) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS sales_daily ("
            " day TEXT, product TEXT, units INTEGER, revenue_eur REAL,"
            " PRIMARY KEY (day, product))"
        )
        db.execute("DELETE FROM sales_daily WHERE day = ?", (day,))
        db.executemany(
            "INSERT INTO sales_daily VALUES (?, ?, ?, ?)",
            [(day, t.product, t.units, t.revenue_eur) for t in totals],
        )
    return len(totals)


@vf.task
def summary(totals: list[Total], load: int, day: str) -> str:
    revenue = sum(t.revenue_eur for t in totals)
    return f"{day}: {load} products, {revenue:.2f} EUR"


flow = vf.Flow("sales", [orders, rates, totals, load, summary], project="sales-etl")

if __name__ == "__main__":
    day = sys.argv[1] if len(sys.argv) > 1 else "2026-12-01"
    folder = Path(sys.argv[2] if len(sys.argv) > 2 else "sales-etl").resolve()
    folder.mkdir(parents=True, exist_ok=True)
    report = vf.run(flow, store=folder / "vetflow.db", day=day, folder=str(folder))
    print(report.run_id, report.state)
    if not report.ok:
        sys.exit(f"tasks: {report.tasks}")
    print(report.outputs["summary"])
