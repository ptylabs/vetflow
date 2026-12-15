# Scheduler

The scheduler decides when a run starts, in which order its tasks execute and
what happens when it stops halfway. This page describes the flow level.

## Ordering

Tasks form a directed acyclic graph. Anything without a pending dependency
runs; independent tasks run in parallel up to a concurrency limit.

```python
flow = vf.Flow("daily-report", max_parallel=4)
```

The graph is checked before the run starts, so cycles and dependencies on
missing tasks are errors and not runtime surprises. Data passes between tasks
as JSON, and today a task that reads an input of the wrong type only fails
when it runs. Checking declared types before the run starts is planned in
[#33](https://github.com/ptylabs/vetflow/issues/33).

## Dependencies

A task runs once every task it depends on is `done`, whether it depends on
them by taking their output as an argument or through `depends_on`. When one
of them fails or is cancelled, the task becomes `skipped`, and so does
everything that depends on it. Conditional dependencies are designed in
[Richer dependencies](design/dependencies.md).

## Task states

| State | Meaning |
| --- | --- |
| `pending` | Waiting for its dependencies, a free slot or the wait before a retry |
| `running` | An attempt is executing |
| `done` | Finished, and its output is stored |
| `failed` | Its last attempt failed and it has no retries left |
| `skipped` | A task it needs did not finish |
| `cancelled` | Stopped by a user |

A run is `running`, `paused`, `succeeded`, `failed` or `cancelled`. Every
transition is stored with timestamp, reason and actor, so the previous state
and the full history of any task are always available. Pausing, cancelling
and retrying are described in [CLI](cli.md#control-semantics).

## Triggers

A run starts in one of two ways, by hand from code or from a cron schedule
while a daemon runs the flow. Each run gets its parameters, for example a
date or a city.

```python
flow.schedule("0 3 * * *", tz="Europe/Madrid", params={"city": "Madrid"})
vf.run(flow, date="2026-12-01")       # by hand, from code
```

Triggers on file changes and events, and backfills over a range of
parameters, are designed in [Operations](design/operations.md).

## Durability

Every state change is committed to the store before the next step starts. If
the process dies, `vf.resume` or a daemon continues from the last committed
state. Finished tasks keep their output and are not run again, and tasks that
were running start again from the beginning, so a task with side effects must
be safe to repeat. A task that had already used some of its retries keeps only
the ones it has left.

Only one process executes a run at a time. It reserves the run in the store and
keeps renewing the reservation while it works. A normal exit frees the run at
once, and after a crash it becomes free when the reservation expires, which
takes 30 seconds by default.

## Two ways to run it

**Embedded.** Your program owns the process. Nothing else to deploy.

```python
vf.run(flow)
```

**Daemon.** One long-lived process runs the schedules of its flows. In
Python it is `vf.serve`, which blocks until Ctrl-C or SIGTERM.

```python
vf.serve([report, cleanup])
```

In Rust it is a library type, so the daemon is your own binary.

```rust
let nightly = Schedule::cron("0 3 * * *", "Europe/Madrid")?;
Daemon::new(Engine::new(default_store()?))
    .flow(report, [nightly])
    .run(shutdown)
    .await?;
```

The daemon also continues any unfinished run of its flows that nobody is
executing, whether it was left by a crash, by a shutdown or by an embedded
program that died. When it is asked to stop, running tasks get a grace period
(ten seconds by default) and those still running afterwards start again in the
next process. A schedule that came due while no daemon was running starts one
run when the daemon starts, however many times it was missed.

A schedule that comes due while its flow still has an unfinished run skips that
occurrence by default, so a flow that takes three minutes on a schedule every
minute runs one at a time. The run counts whether it is executing, paused or
left by a crash, and wherever it was started from. A schedule can instead wait
and start one run as soon as the flow is free, or allow runs to overlap.

```rust
let every_minute = Schedule::cron("* * * * *", "UTC")?.on_overlap(Overlap::Wait);
Daemon::new(Engine::new(default_store()?))
    .flow(report, [every_minute])
    .max_runs(4)
    .run(shutdown)
    .await?;
```

`max_runs` limits how many runs the daemon executes at the same time, all
flows together, and the others wait their turn. There is no limit by default.
Skipped occurrences only appear in the daemon's log for now, not in the
history of any run.

The commands that inspect and control runs are in [CLI](cli.md).

Both modes read and write the same store, so a flow can be developed embedded
and scheduled by the daemon without changes.
