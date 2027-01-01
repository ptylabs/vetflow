# Schedules and the daemon

A flow run by hand with `vf.run` lives as long as the program that runs it.
Most pipelines need more than that. They have to run every night or every
ten minutes, and they have to recover on their own when something stops them.
That is the job of the daemon, a long-lived process that starts runs when
their schedules come due and continues the runs that were left unfinished.

## Two ways to run a flow

**Embedded.** Your program calls `vf.run` or `Engine::run`, waits for the run
to end and goes on. Nothing else is needed, which suits scripts, notebooks,
tests and jobs started by another scheduler such as cron or CI.

**Daemon.** One process keeps a set of flows going. In Python it is
`vf.serve`, which blocks until Ctrl-C or SIGTERM.

```python
report.schedule("0 7 * * *", tz="Europe/Madrid", params={"city": "Madrid"})
cleanup.schedule("30 3 * * 0")

if __name__ == "__main__":
    vf.serve([report, cleanup])
```

In Rust it is a library type, so the daemon is your own binary.

```rust
let morning = Schedule::cron("0 7 * * *", "Europe/Madrid")?
    .params(json!({ "city": "Madrid" }))
Daemon::new(Engine::new(default_store()?))
    .flow(report, [morning])
    .flow(cleanup, [Schedule::cron("30 3 * * 0", "UTC")?])
    .run(shutdown)
    .await?
```

`shutdown` is a `CancellationToken`, and the daemon stops when it is
cancelled, for example from a Ctrl-C handler. Both modes read and write the
same store, so a flow can be developed embedded and scheduled by a daemon
without changes, and a run started by hand is continued by the daemon if its
program dies.

A daemon also starts the runs that are asked for from a terminal with
[`vetflow run`](cli.md#starting-a-run), or from Rust with `Store::start`, so a
flow without schedules can be served just to be run on demand.

## Schedules

A schedule is usually a cron expression, a time zone and the parameters of the
runs it starts. It can also [count from another run](#schedules-without-a-cron)
or wait for [an event](#runs-that-an-event-starts) or [a file](#runs-that-a-file-starts).

| Expression | Runs |
| --- | --- |
| `*/10 * * * *` | every ten minutes |
| `5 */3 * * *` | at five past every third hour |
| `30 4 * * *` | every day at 04:30 |
| `0 9 * * 1-5` | at nine on weekdays |
| `*/30 * * * * *` | every thirty seconds, with a sixth field for seconds first |

The time zone is an IANA name such as `Europe/Madrid`, and `UTC` by default.
A schedule in a local time zone follows its changes of time, so `0 7 * * *`
in Madrid runs at seven local time in winter and in summer.

The parameters must cover every run parameter the flow needs. In Python,
`flow.schedule` checks this when it is called and raises a `TypeError` naming
the missing ones, so a schedule that would fail at three in the morning fails
when the program starts instead. A flow can have several schedules, each with
its own parameters, such as one per city.

A flow passed to the daemon without any schedule is not started by it, but
its unfinished runs are still continued, which is a way to let a daemon look
after runs started by hand.

## Schedules without a cron

Some work has no place in the calendar. It has to run once, or some time after
the last run, or when another flow has finished.

```python
launch.schedule(at="2027-01-15T09:00", tz="Europe/Madrid")
sync.schedule(every=timedelta(minutes=20))
crawl.schedule(every=timedelta(hours=6), since="end")
report.schedule(after=vf.after(export, delay=timedelta(minutes=30)))
```

| Python | Rust | A run starts |
| --- | --- | --- |
| `at` | `Schedule::at("2027-01-15T09:00", "Europe/Madrid")?` | once, at that time |
| `every` | `Schedule::every(time)` | when the daemon first sees the schedule, and then that long after each run it starts |
| `every` with `since="end"` | `Schedule::every_after_end(time)` | the same, but counting from when the last run of the flow ended, whoever started it |
| `after` | `Schedule::after(After::new("export", Outcome::Succeeded))` | when runs of another flow end |

The time already waited is not lost when the daemon restarts. In Python a length
of time is a number of seconds or a `timedelta`.

`vf.after` waits for runs that succeeded unless `outcome` is `"failed"` or
`"ended"`, which means in any way. `delay` waits some more after that, and
`count` starts one run for every so many of them, such as a daily total after
four readings. The run can ask for their ids with a parameter called
`after_runs`, and read what a task returned in them.

```python
@vf.task
def total(ctx: vf.Context, after_runs: list[str]) -> float:
    return sum(ctx.output_of(run, read, returns=float) for run in after_runs)


report.schedule(after=vf.after(readings, count=4))
```

Only runs that end after the daemon first saw the schedule count, each one
once, and also those that end while no daemon is running. The other flow can be
served by another process, or run by hand, as long as it uses the same store. It
is looked for in the same project unless `project` names another. Replays do not
count. In Rust `ctx.output_of(run, "read")` gives the same, and the ids are in
`ctx.params["after_runs"]`. When the output has a [data label](labels.md), the
task that reads it has to declare that label.

## Runs that an event starts

Many flows have to run because something happened elsewhere, such as an invoice
that was created. Instead of asking every minute whether there is one, the other
side can say it with an event, which is a name and some data.

```python
@vf.task
def register(event: Invoice) -> None: ...


invoices = vf.Flow("invoices", [register])
invoices.schedule(event="invoice.created")
```

In Rust it is `Schedule::on_event("invoice.created")`, and `ctx.params["event"]`
has the data. Any program that can reach the store sends the event, from the
command line, from Python or from Rust.

```sh
vetflow event invoice.created --data '{"id": 1204, "total": 80.5}'
```

```python
vf.send_event("invoice.created", {"id": 1204, "total": 80.5})
```

```rust,ignore
let created = Event::new("invoice.created").data(json!({ "id": 1204 }));
store.send_event("shop", &created, "billing")?;
```

An event belongs to a project, like the flows. The command takes the one that is
being served when there is only one, and Python the one of the file that sends
it, and both can be told another.

Each event starts one run of each flow of the project that has a schedule for
that name. It is written in the store, so those sent while no daemon runs are
received when one starts, in the order they were sent. Only the ones sent after
the daemon first saw the schedule count. When the flow still has a run going the
event waits for its turn, and `on_overlap="allow"` starts all the runs at once.
Sending the same event twice starts two runs, so a task whose work must happen
once has to look at the data, or use the [cache](cache.md).

The data is encrypted like the params of a run, and it stays in the store until
`vetflow prune` deletes the events of that age. Destroying the content of a run
with `vetflow shred` also deletes the event that started it, even if another flow
had not received it yet.

## Runs that a file starts

Other flows have to run when a file lands in a folder, or when one changes.

```python
@vf.task
def load(files: list[Path]) -> int: ...


sales = vf.Flow("sales", [load])
sales.schedule(files="inbox/*.csv")
```

In Rust it is `Schedule::on_change("inbox/*.csv")?`, and `ctx.params["files"]` has
the list of absolute paths. `*` and `?` match anything within a name, and `**`
matches folders at any depth. A path that is not absolute begins in the folder of
the process, or in the one of its file in a manifest.

The daemon looks at the files every second. One that is seen for the first time
may still be half written, so the run only gets it once its size and its time of
change have stayed the same for two seconds. `settle` changes how long that is,
for a source that writes slowly. Files that arrive together go together in one
run, which waits until all of them have settled. If they never stop arriving, the
ones that have settled go after ten times that long.

The files that were already there when the daemon first saw the schedule do not
count until they change. From then on nothing is missed, and what changes while no
daemon runs starts a run when one does. While the flow has a run going the changes
wait and go together in the next one. A file that is deleted starts nothing. If
the task moves each file away once it is done with it, the folder shows what is
left to do.

The store keeps no names of the files, only a keyed hash of each one, and the
paths in the params of the run are encrypted like the rest.

## Schedules that end

A schedule goes on for ever unless it is told when to stop, by whichever of
these comes first.

```python
prices.schedule("0 */6 * * *", tz="Europe/Madrid", until="2027-03-31")
survey.schedule("0 9 * * *", max_runs=40)
import_archive.schedule("0 * * * *", until_succeeded=1)
```

| Python | Rust | The schedule ends |
| --- | --- | --- |
| `until` | `.until("2027-03-31")?` | after that day, or after a time such as `2027-03-31T18:00`, in its time zone |
| `max_runs` | `.max_runs(40)` | once it has started that many runs, however they end |
| `until_succeeded` | `.until_succeeded(1)` | once that many of its runs have succeeded |

A task can also decide that the work is done. `ctx.end_schedule()` ends the
schedule that started its run as soon as the attempt succeeds.

```python
@vf.task
def collect(ctx: vf.Context) -> int:
    missing = days_without_data()
    if not missing:
        ctx.end_schedule()
    return len(missing)
```

The run that is going when a schedule ends finishes as usual. The end is kept in
the store, so starting the daemon again does not bring the schedule back.
`vetflow schedules` lists every schedule with the runs it has started, when it
comes due next, and when and why it ended. `vetflow schedules --restart <flow>`
begins those that ended again with their count at zero, and so does declaring
one with a later day or a larger number, which goes on from its count.

## What the daemon does

Once a second, the daemon looks at the store and

- starts a run for each schedule that came due
- continues any unfinished run of its flows that no process is executing,
  such as one left by a crash, by a daemon that stopped or by a `vf.run` that
  was killed
- lets the runs it executes carry on, up to its limit

Everything it does goes to its log, which `vf.serve` prints to stderr. Each
schedule that fires, each run it continues and each failed attempt of a task
is one line. Under the [supervisor](supervisor.md) these lines end up in the
service journal.

```text
INFO daemon started flows=["weather/report", "weather/cleanup"]
INFO schedule fired run=01M9W80FC6ER7THRJTAD92GMXW flow=report schedule=cron 0 7 * * * Europe/Madrid
INFO executing run run=01M9W80FC6ER7THRJTAD92GMXW flow=report
INFO run stopped run=01M9W80FC6ER7THRJTAD92GMXW state=succeeded
```

Several daemons can share one store, each serving its own flows. A schedule
due at a given time starts exactly one run even when two daemons serve the
same flow, because firing it is a single change in the store that only one of
them can make.

## Missed occurrences

When no daemon was running at the time a schedule came due, for example
because the machine was off, the schedule starts one run as soon as a daemon
starts, however many times it was missed. A flow every ten minutes that was
off for a day runs once on startup, not 144 times. One run per missed interval
is what a [backfill](#backfills) is for.

## Intervals

A flow that loads the data of a day should be told which day, instead of
looking at the clock, so that the run of last Tuesday can be repeated today. A
schedule with `interval` gives each run two more parameters. `interval_end` is
the time the schedule came due, and `interval_start` is the time it came due
before that.

```python
@vf.task
def load(interval_start: str, interval_end: str) -> int:
    return copy_orders(since=interval_start, until=interval_end)


sales = vf.Flow("sales", [load])
sales.schedule("0 0 * * *", tz="Europe/Madrid", interval=True)
```

The run that starts on the midnight after 1 November gets
`2026-11-01T00:00:00+01:00` and `2026-11-02T00:00:00+01:00`. In Rust it is
`Schedule::interval()`, and in a manifest `interval = true`. After an outage
the one run that starts covers the first interval that was missed.

## Backfills

A backfill runs a flow once for each interval of a range of dates, to load the
past of a new flow or the days that an outage left out.

```python
for day in vf.backfill(sales, "2026-11-01", "2026-11-30", tz="Europe/Madrid"):
    print(day.start, day.state, day.run_id)
```

```rust
let november = Backfill::new("2026-11-01", "2026-11-30", "1d")?.time_zone("Europe/Madrid")?;
let intervals = engine.backfill(&sales, &november).await?;
```

Both days are included. `every` is the length of an interval, a day unless it
says another one such as `6h`, `1w` or `1mo`, and each run gets the same two
parameters as above besides those given to the backfill. One run executes at a
time unless `parallel` allows more.

Only what is missing runs. An interval that has a succeeded run with exactly
the same parameters is left alone, whether a backfill or the schedule started
it, and a run that was cut short is continued. A backfill that stopped halfway
goes on where it was when it is started again, and one that ended with failures
tries only those. A run that fails does not stop the others. To run everything
again, use `force`.

When a daemon serves the flow, `vetflow backfill` does the same from a terminal
without touching its code, see
[Watching and steering runs](cli.md#running-a-flow-over-past-dates). A backfill
that starts while the schedule keeps working runs beside it.

## A run that is still going

A schedule can come due while the previous run of its flow has not finished,
such as a flow that takes twelve minutes on a schedule every ten. By default
the daemon skips that occurrence, writes a line to its log, and starts the
next run at the following occurrence after the flow is free. `vetflow schedules` counts
them in `SKIPPED`, and with `--json` it says when the last one was and for which run. A run counts as
unfinished whether it is executing, paused or left by a crash, and wherever it
was started from.

A schedule can choose otherwise, and one that starts once, after the last run
ended or after another flow waits instead of skipping.

```python
flow.schedule("* * * * *", on_overlap="wait")
```

```rust
let every_minute = Schedule::cron("* * * * *", "UTC")?.on_overlap(Overlap::Wait)
```

| Python | Rust | When the flow still has an unfinished run |
| --- | --- | --- |
| `"skip"` (default) | `Overlap::Skip` | The occurrence is dropped, and the next one is tried |
| `"wait"` | `Overlap::Wait` | One run starts as soon as the flow is free |
| `"allow"` | `Overlap::Allow` | A run starts anyway, and the runs overlap |

Skipped occurrences only appear in the daemon's log, not in the history of
any run.

## How many runs at once

`vf.serve(flows, max_runs=n)` in Python and `Daemon::max_runs(n)` in Rust
limit how many runs one daemon executes at the same time, all flows together.
Other runs that are due or free wait their turn, and while they wait they
already show as running in `vetflow runs`. There is no limit by default, and
each run still limits its own tasks with the flow's `max_parallel`.

## Stopping

Ctrl-C or SIGTERM asks the daemon to stop. It starts nothing new, gives the
running tasks up to ten seconds to finish, stops the rest and frees its runs,
which the next daemon continues where they were. `Daemon::grace` changes the
ten seconds in Rust. [Crashes and resume](durability.md) explains what
happens to the tasks that were stopped.

To keep a daemon running across reboots and crashes, register it with the
[supervisor](supervisor.md).
