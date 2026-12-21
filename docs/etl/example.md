# A complete example

This chapter walks through one ETL that uses the ideas of the guide, in
[`examples/sales_etl.py`](https://github.com/ptylabs/vetflow/blob/main/examples/sales_etl.py).
It loads one day of sales. It downloads the day's orders from a source that
fails now and then, converts every order to euros with that day's exchange
rates, adds them up per product and writes the totals to a SQLite database.
The source is simulated inside the file, so the example runs anywhere without
a network, and CI runs it on every change.

```sh
uv run python examples/sales_etl.py 2026-12-01 /tmp/sales
```

```text
01M9WEZBN688F0R5CKV5111Z9W succeeded
2026-12-01: 3 products, 1726.15 EUR
```

## The flow

```text
orders ─┐
        ├─ totals ─ load ─ summary
rates  ─┘
```

```python
flow = vf.Flow("sales", [orders, rates, totals, load, summary], project="sales-etl")
```

Each task is one thing that can fail, or one transformation worth looking at,
as [Shaping the flow](shape.md) suggests. `orders` and `rates` call different
sources, so they run at the same time and fail on their own. The run
parameters are the day and the folder to work in, so every run says what it
covers.

## Extract the orders

```python
@vf.task(retries=3)
def orders(day: str, folder: str) -> str:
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
```

The task reads every page in one go, so its output is the whole day or
nothing. It writes the orders to a file and returns the path, since a day of
orders is more than a task's output should hold. The file is written under a
temporary name and renamed at the end, so a file under the final name is
always complete, and a day already on disk is not downloaded again. That makes
the file itself the cache, which is safer than `cache=True` for a task that
returns a path, because the cache cannot tell when the file was deleted.

The simulated source fails the first time it is asked for page 2, as a busy
API sometimes does. The first attempt fails, and the second one, 200 ms
later, gets every page. The history of the task keeps the error.

```text
AT                   ATTEMPT  STATE    ACTOR      REASON
2026-12-15 10:01:43  0        pending  scheduler
2026-12-15 10:01:43  1        running  scheduler
2026-12-15 10:01:43  1        pending  policy     retry in 200ms: ConnectionError: 503 Service Unavailable
2026-12-15 10:01:43  2        running  scheduler
2026-12-15 10:01:43  2        done     scheduler
```

The retry asked for page 1 again, since a retry repeats the whole task. For
three pages that is fine. For hundreds, the task would keep the pages it
already has, as [Extract](extract.md#pages) explains.

## Extract the rates

```python
@vf.task(cache=True, retries=3)
def rates(day: str) -> dict[str, float]:
    return fetch_rates(day)
```

The exchange rates of a past day do not change and are small, so they are
cached. A second run for the same day takes them from the store without
calling the source.

## Transform

```python
@vf.task
def totals(orders: str, rates: dict[str, float]) -> list[Total]:
    by_product: dict[str, Total] = {}
    for order in json.loads(Path(orders).read_text()):
        total = by_product.setdefault(order["product"], Total(order["product"], 0, 0))
        total.units += order["units"]
        total.revenue_eur += order["units"] * order["price"] * rates[order["currency"]]
    return [
        Total(t.product, t.units, round(t.revenue_eur, 2))
        for t in sorted(by_product.values(), key=lambda t: t.product)
    ]
```

`totals` receives the path of the orders and the rates, because its
parameters are named after those tasks. It is a pure function of its inputs,
so it can run any number of times, and it returns only the totals, a few rows
that are fine to store. The return hint `list[Total]` is checked, and the next
task receives `Total` objects again.

## Load

```python
@vf.task(retries=2)
def load(totals: list[Total], day: str, folder: str) -> int:
    with sqlite3.connect(Path(folder) / "sales.db") as db:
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
```

The load replaces the rows of its day in one transaction, as in
[Load](load.md). However many times it runs, by a retry, after a crash or by a
second run for the same day, the table ends with the same three rows. CI
checks exactly that, running the example twice and counting the rows. The
task returns how many rows it wrote, which `vetflow task` then shows.

## Run it twice

```sh
uv run python examples/sales_etl.py 2026-12-01 /tmp/sales
vetflow --store /tmp/sales/vetflow.db show <second run>
```

```text
TASK     STATE  PREV     ATTEMPT  STARTED              DURATION  CACHE
orders   done   running  1        2026-12-15 10:01:59  0ms       -
rates    done   pending  0        -                    -         hit
totals   done   running  1        2026-12-15 10:01:59  0ms       -
load     done   running  1        2026-12-15 10:01:59  0ms       -
summary  done   running  1        2026-12-15 10:01:59  1ms       -
```

The second run found the orders on disk, took the rates from the cache, so
`rates` never ran, and replaced the day's rows with the same totals.

## Taking it further

To run it every morning for the day before, give it a first task that turns a
missing day into yesterday and a schedule, as in
[Running on a schedule](schedule.md), and serve it with `vf.serve`. To keep it
running on a server, register it with the supervisor, as in
[Operating it](operate.md). For a real source, replace `fetch_orders_page`
and `fetch_rates` with HTTP calls that have timeouts and respect the source's
limits, as in [Extract](extract.md).

[`examples/weather.py`](https://github.com/ptylabs/vetflow/blob/main/examples/weather.py)
does that against a real public API. It downloads a week of weather for
Madrid and Oslo from Open-Meteo, which needs no key, with one task per city
that retries network errors, gives up on an attempt after 20 seconds and is
cached by day, and a last task that writes a Markdown report comparing both.

```sh
uv run python examples/weather.py 2026-12-14 /tmp/weather
```

Run it a second time and neither city is downloaded again. With
`WEATHER_SAVED=examples/weather` it reads saved responses instead of calling
the API, which is how CI runs it.
