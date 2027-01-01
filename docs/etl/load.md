# Load

The load is where an ETL changes the world outside it, and where a repeated
run can do harm. A retry, a run continued after a crash, a `vetflow retry` the
next morning or a deliberate rerun of last Tuesday will all run the load
again. Every one of them has to leave the database as if the load had run
once.

## Replace what the run covers

The simplest load that is safe to repeat deletes what this run is about and
writes it again, inside one transaction.

```python
@vf.task(retries=2)
def load(totals: list[Total], day: str) -> int:
    with psycopg.connect(DATABASE_URL) as db:
        db.execute("DELETE FROM sales_daily WHERE day = %s", (day,))
        with db.cursor().copy("COPY sales_daily (day, product, units, revenue_eur) FROM STDIN") as copy:
            for t in totals:
                copy.write_row((day, t.product, t.units, t.revenue_eur))
    return len(totals)
```

The transaction commits when the `with` block ends, so readers see either the
old rows of that day or the new ones, never a mix, and a crash in the middle
leaves the old rows in place. This is why runs that say what they cover, a
day here, are so useful. The run knows exactly which rows are its own.

## Upsert what has a key

When records have a stable id of their own, an upsert writes each one once
however many times it runs.

```python
db.executemany(
    """
    INSERT INTO recalls (recall_number, firm, product, classification, report_date)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (recall_number) DO UPDATE SET
        classification = EXCLUDED.classification,
        report_date = EXCLUDED.report_date
    """,
    rows,
)
```

Check that the key really is stable and unique. In the newsroom test, openFDA
leaves the recall number as `N/A` until one is assigned, so an upsert on that
column would have merged unrelated recalls into one row. The key became the
recall number when there is one, and otherwise a hash of the firm, the
product and the date of the report.

## Append only with a guard

Some loads have to append, an event log or a ledger. Appending is safe to
repeat only if the second append can tell that the first one happened. Record
the run that wrote each batch, and skip a batch that is already there.

```python
@vf.task
def append_events(events: list[Event], day: str) -> int:
    with psycopg.connect(DATABASE_URL) as db:
        already = db.execute("SELECT 1 FROM loaded_batches WHERE day = %s", (day,)).fetchone()
        if already:
            return 0
        db.executemany("INSERT INTO events VALUES (%s, %s, %s)", [e.row() for e in events])
        db.execute("INSERT INTO loaded_batches (day) VALUES (%s)", (day,))
    return len(events)
```

The check and the inserts share a transaction, so a crash between them cannot
leave the events written without the record.

## One connection per task

A task that opens its own connection, uses it and closes it is the easiest to
retry, since nothing survives from the failed attempt. Tasks run on separate
threads, so a connection shared between tasks needs a pool, such as
`psycopg_pool.ConnectionPool`, created once at module level.

Do not pass a connection or a cursor from one task to the next. Outputs are
JSON in the store, so the next task would receive nothing useful, and after a
crash it may run in another process entirely.

## Bulk loads

For more than a few thousand rows, `executemany` with one `INSERT` per row is
slow. Use the database's bulk path, `COPY` in Postgres, as above, or a
multi-row `INSERT` in SQLite and MySQL. In the newsroom test, each month of
the chess archive went into Postgres as about 12,000 aggregated rows with
`COPY`.

## Return a count

A load's output is the best place to say what it did, usually the number of
rows written. It costs nothing, it shows up in `vetflow task`, and it lets a
later task check that the load wrote what was expected.

```python
@vf.task
def check(load: int, totals: list[Total]) -> None:
    if load != len(totals):
        raise ValueError(f"loaded {load} rows, expected {len(totals)}")
```

That tells whether the load did its work, and not whether the source gave what it
usually gives. Compare the count with the one of earlier runs for that, so that an empty
file or half a day of orders does not go unnoticed.

```python
@vf.task(verify=[vf.usual(within=0.4, across="day")], on_reject=vf.escalate())
def load(totals: list[Total], day: str) -> int: ...
```

[Comparing with earlier runs](../verification.md#comparing-with-earlier-runs) explains
which runs count and what to do when the usual value changes.
