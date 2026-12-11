# Scheduler

The scheduler decides when a run starts, in which order its tasks execute and
what happens when it stops halfway. This page describes the flow level.

## Ordering

Tasks form a directed acyclic graph. Anything without a pending dependency
runs; independent tasks run in parallel up to a concurrency limit.

```python
flow = vf.Flow("daily-report", max_parallel=4)
```

The graph is checked before the run starts: cycles, missing tasks and type
mismatches between outputs and inputs are errors, not runtime surprises.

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

## Triggers

```python
flow.schedule(cron="0 3 * * *", tz="Europe/Madrid")
flow.on_change("data/*.csv")          # file or directory changed
flow.on_event("invoice.created")      # event pushed through the API or CLI
vf.run(flow, date="2026-12-01")       # manual, from code
```

Each run gets parameters (for example a date). `vetflow backfill` creates one
run per missing parameter value in a range, respecting `max_parallel`.

## Durability

Every state change is committed to the store before the next step starts. If
the process dies, `vetflow resume` continues from the last committed state:
finished tasks keep their output, running tasks restart from scratch (tasks
must therefore be idempotent, or use the journal for side effects).

## Two ways to run it

**Embedded.** Your program owns the process. Nothing else to deploy.

```python
vf.run(flow, store="runs.db")
```

**Daemon.** One small binary runs the schedules of every registered flow and
exposes status over a local API.

```sh
vetflow serve --store runs.db flows/
vetflow status daily-report
vetflow logs daily-report --task summarize
vetflow replay <run-id> --from summarize
```

Both modes read and write the same store, so a flow can be developed embedded
and scheduled by the daemon without changes.
