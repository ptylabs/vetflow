# Shaping the flow

The first design decision of an ETL is where to cut it into tasks. vetflow
does not care how big a task is, but the cut decides what a retry repeats,
what can run in parallel, what is cached and what the history can tell you.

## Cut at what can fail

A task is retried as a whole, so a good task does one thing that can fail on
its own. A first version often looks like this.

```python
@vf.task(retries=3)
def everything(day: str) -> int:
    orders = download_orders(day)
    rates = download_rates(day)
    totals = add_up(orders, rates)
    return write_to_database(totals)
```

When the database is down for a minute, the retry downloads the orders and
the rates again before it reaches the write. When the rates API fails, the
history says `everything failed`, which does not say much. Split along the
calls that can fail on their own, and each retry repeats only what failed.

```python
@vf.task(retries=3)
def orders(day: str) -> str: ...

@vf.task(cache=True, retries=3)
def rates(day: str) -> dict[str, float]: ...

@vf.task
def totals(orders: str, rates: dict[str, float]) -> list[Total]: ...

@vf.task(retries=2)
def load(totals: list[Total], day: str) -> int: ...
```

`orders` and `rates` do not depend on each other, so they run at the same
time. A failed `load` repeats only the write. And the history now shows which
stage failed, how often and why.

Do not go further than that. A task per row, or a task per line of code, adds
bookkeeping without adding anything a retry or a reader needs. The rule of
thumb is one task per call to the outside world, plus one task per
transformation worth looking at on its own.

## Return where the data is, not the data

Every output is written to the store, and every task that depends on it reads
it back. That is right for a list of totals, a count, a path, a date or a
small dictionary of exchange rates. It is wrong for a million rows.

```python
@vf.task(retries=3)
def orders(day: str, folder: str) -> str:
    path = Path(folder) / f"orders-{day}.json"
    download_to(path, day)
    return str(path)          # a path, not the orders
```

The next task opens the file. Large data goes to a file, a table or a bucket,
and the output says where. [Large files](large-files.md) goes into the
details.

## Fan out with a factory

When the list of sources comes from another task,
[one task per element of it](../tasks.md#one-task-per-element-of-a-list) is the
way. When you know the sources as you write the flow, such as four feeds or
three regions, write the function once and make one task per source. Each
source then fails, retries and shows up in the history on its own.

```python
SPEEDS = ["bullet", "blitz", "rapid", "classical"]


def leaders_of(speed: str):
    def leaders() -> list[dict]:
        return get_json(f"https://lichess.org/api/player/top/50/{speed}")["users"]

    return vf.task(leaders, name=f"leaders_{speed}", retries=3)


fetches = [leaders_of(speed) for speed in SPEEDS]


@vf.task
def load_leaders(leaders_bullet, leaders_blitz, leaders_rapid, leaders_classical) -> int:
    ...


flow = vf.Flow("chess_live", [*fetches, load_leaders])
```

The parameter names of `load_leaders` match the task names, which is how it
receives each list. A loop over the sources inside one task would be shorter,
and one slow or failing source would hold up the rest.

## Put the variable part in the run parameters

What a run is about, the day, the month or the region, belongs in its run
parameters. A run for `day="2026-12-01"` can be repeated, compared with the
run for the next day, retried, and run again a month later to rebuild that
day. A run that works out "whatever is new" by itself cannot be repeated,
because next time something else will be new.

```python
report = vf.run(flow, day="2026-12-01", folder="/srv/sales")
```

Keep the parameters to what changes the work. They are all part of the cache
key, so a parameter that only changes a log message stops every cached task
from being reused. [Running on a schedule](schedule.md) shows how a scheduled
run decides its day.

## Keep transformations pure

A transformation that only reads its inputs and returns a value is the
easiest task to reason about. It can run twice, it can be cached, and it can
be tested by calling the function with a small input, since the decorator
leaves the function as it was.

```python
def test_totals_converts_to_euros():
    orders_file = write_orders([{"product": "tea", "units": 2, "price": 3.0, "currency": "USD"}])
    assert totals(orders_file, {"USD": 0.9}) == [Total("tea", 2, 5.4)]
```

Side effects, writing to the database, sending a message, moving a file, are
best kept in the tasks at the edges of the flow, where it is clear what has
to be safe to repeat.
