# Running on a schedule

A scheduled ETL answers two questions on every run. When does it start, and
what does it cover? The first is a cron expression. The second takes more
thought, because the parameters of a schedule are fixed when it is declared,
while the day a run should cover changes every day.

## How often

Run as often as the data changes and the consumers need it, and no more.
Every run adds to the history, and every run spends requests from the
source's limits. In the newsroom test the schedules followed the sources.

| Flow | Schedule | Why |
| --- | --- | --- |
| Hacker News, GitHub, news | every 15 minutes | changes all the time |
| NASA feeds | every 3 hours | updated a few times a day |
| FDA and clinical trials | every 6 hours | updated daily |
| Correlations over years | once a day at 04:30 | the input changes slowly |
| Front page by a language model | every 2 hours | each run costs money |

Spread the minutes. Schedules that all fire at `0 * * * *` start together,
compete for the same machine and the same APIs, and make the logs harder to
read. `5 */3 * * *` and `15 */6 * * *` are as good and do not collide.

Use the time zone of the people who care about the result, with `tz=`, so a
report "every morning at seven" stays at seven when the clocks change.

## What a run covers

A schedule's parameters are the same for every run it starts, so they cannot
say "yesterday". There are two good ways to let each run find its own part of
the data.

**Work out the day in the first task.** Give the flow an optional `day`
parameter, and let a first task turn a missing day into yesterday. Runs from
the schedule cover yesterday, and a run by hand can name any day.

```python
@vf.task
def which_day(day: str | None = None) -> str:
    return day or (date.today() - timedelta(days=1)).isoformat()


@vf.task(retries=3)
def orders(which_day: str, folder: str) -> str: ...


flow.schedule("30 6 * * *", tz="Europe/Madrid", params={"folder": "/srv/sales"})
```

The day a run covered is then the output of `which_day`, visible in
`vetflow show` and `vetflow task`, and every task after it gets it as an
input.

**Ask the destination what is missing.** For data that arrives in parts, such
as monthly archives, let the first task pick the oldest part that is not
loaded yet. Every run then does the next part, a run that fails leaves its
part to be picked again, and after a long outage the flow catches up on its
own, one part per run.

```python
@vf.task
def next_month(folder: str) -> str | None:
    loaded = {row[0] for row in db.execute("SELECT month FROM loaded_months")}
    pending = [m for m in available_months() if m not in loaded]
    return pending[0] if pending else None
```

The chess archive of the newsroom test worked this way, every ten minutes,
and loaded 49 months in one night. Its later tasks returned early when
`next_month` was `None`.

## Runs that take longer than the interval

When a run is still going as its schedule fires again, the daemon skips that
occurrence by default and tries at the next one. For an ETL this is nearly
always right, since two runs of the same flow would compete for the same
rows. A run that is paused or was left by a crash counts as still going too,
so a stuck run is noticed, not piled upon.

A schedule can wait instead, with `on_overlap="wait"`, so one run starts as
soon as the flow is free, or allow runs to overlap with `on_overlap="allow"`,
which only suits flows whose runs never touch the same data. [Schedules and the daemon](../scheduler.md#a-run-that-is-still-going)
has the details.

## After an outage

When no daemon was running for a while, each schedule starts one run when the
daemon comes back, not one per missed occurrence. A flow that works out its
own day covers yesterday and not the days in between, so those days need a
backfill. A flow that asks the destination what is missing catches up by
itself.

## Backfills

A backfill runs the flow once for each day of a range, one after the other, so
the runs do not compete with each other or with the daemon for the same API.

```python
days = vf.backfill(flow, "2026-11-01", "2026-11-30", folder="/srv/sales")
print([day.start for day in days if not day.ok])
```

Each run gets its day in the parameters `interval_start` and `interval_end`,
which the flow has to use in place of a `day` of its own, and a schedule gives
the same two with `interval=True`. Each one is an ordinary run with its own
history. Days that already have a succeeded run are left out, so calling it
again tries only those that failed, and `force=True` runs them all. Because
every load replaces the rows of its day, loading one twice does no harm.
