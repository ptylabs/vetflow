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

| Form | Runs when |
| --- | --- |
| `depends_on=[a]`, or passing `a`'s output as an argument | `a` finished |
| `depends_on=vf.verified(a)` | `a` passed all its verifiers |
| `depends_on=vf.changed(a)` | `a`'s output differs from the last run |
| `depends_on=vf.when(a.ok & (a.out.rows > 0))` | the condition is true |
| `depends_on=vf.any_of(a, b)` | the first of them finished |

A task whose condition is false is `skipped`, and so is everything that
depends only on it.

## Task states

| State | Meaning |
| --- | --- |
| `pending` | Waiting for its dependencies or a free slot |
| `running` | An attempt is executing |
| `waiting` | Paused for a human: approval gate or `escalate` |
| `done` | Finished; it declares no verifiers |
| `verified` | Finished and every verifier passed |
| `failed` | An error or a rejected check its policy could not fix |
| `skipped` | A condition was false or a needed task did not finish |
| `cancelled` | Stopped by a user |

A run is `running`, `paused`, `succeeded`, `failed` or `cancelled`. Every
transition is stored with timestamp, reason and actor, so the previous state
and the full history of any task are always available. Pausing, cancelling
and retrying are described in [CLI](cli.md#control-semantics).

## Triggers

```python
flow.schedule("0 3 * * *", tz="Europe/Madrid", params={"city": "Madrid"})
flow.on_change("data/*.csv")          # file or directory changed
flow.on_event("invoice.created")      # event pushed through the API or CLI
vf.run(flow, date="2026-12-01")       # manual, from code
```

Schedules work today, the other triggers are planned. Each run gets
parameters (for example a date). `vetflow backfill` creates one
run per missing parameter value in a range, respecting `max_parallel`.

## Durability

Every state change is committed to the store before the next step starts. If
the process dies, `vetflow resume` continues from the last committed state:
finished tasks keep their output, running tasks restart from scratch (tasks
must therefore be idempotent, or use the journal for side effects). A task that
had already used some of its retries keeps only the ones it has left.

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

The `vetflow serve` binary will load flows from a manifest:

```sh
vetflow serve flows/
vetflow runs --flow daily-report
vetflow ui
vetflow replay <run> --from summarize
```

The full command set and the terminal UI are in [CLI](cli.md).

Both modes read and write the same store, so a flow can be developed embedded
and scheduled by the daemon without changes.
