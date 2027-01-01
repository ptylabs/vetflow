# Coming from Airflow

Whatever your DAG achieves, this chapter shows how to do it here. It is not a way to run
the DAG as it is. Your functions, queries and commands stay the same, and what changes is
the code around them, which usually gets shorter.

Three things are different from the start.

- There is nothing to install next to your code. No database, scheduler or web server has
  to be up, a run is a call to a function, and the state is in a file.
- A flow is ordinary Python. Importing the file does nothing but define it, and no code
  runs every few seconds to find out what changed.
- A task gets the outputs of others as its parameters, and that is also what puts them in
  order.

| In Airflow | Here |
| --- | --- |
| `DAG`, `@dag` | `vf.Flow`, with the list of its tasks |
| `PythonOperator`, `@task` | `@vf.task` |
| XCom | A parameter named like the other task |
| `a >> b` | The same parameter, or `depends_on` when no value goes from one to the other |
| `BashOperator` | [`vf.shell`](#commands-and-dates) |
| `{{ ds }}`, `data_interval_start` | The parameter [`interval_start`](#commands-and-dates) |
| `params`, `dag_run.conf` | Parameters of the [run](tasks.md#running-a-flow), which any task reads by their name |
| `BranchPythonOperator`, `ShortCircuitOperator` | [`vf.when`](#branches) |
| Sensors | [`vf.wait_until`](#sensors), `vf.wait_for` for an event, and a [schedule on files](scheduler.md#runs-that-a-file-starts) |
| `trigger_rule` | [`run_if`](#when-something-fails), and `vf.any_of` for `one_success` |
| `expand` | [`map`](tasks.md#one-task-per-element-of-a-list) |
| `TaskGroup` | [`Flow.as_task`](tasks.md#a-flow-inside-another-one), a flow inside another |
| `TriggerDagRunOperator`, `ExternalTaskSensor`, assets | A schedule [after another flow](#a-flow-after-another) |
| Connections and hooks | [Secrets](#services-and-passwords) and the library of the service |
| Pools | [`vf.pool`](tasks.md#limits-shared-between-runs) |
| `execution_timeout`, `retry_delay` | `timeout`, `retry_delay` |
| `on_failure_callback` | [`on_failure`](#when-something-fails) |
| A deadline or an SLA | `succeeds_every` and `takes_at_most` |
| `catchup`, `airflow backfill` | [`vetflow backfill`](#the-past) |
| `ApprovalOperator` | [`vf.approve`](verification.md) |
| `dag.test()` | `vf.run(flow)`, which is also how it runs in earnest |
| Clearing a task | `vetflow retry <run>/<task>` |

## Functions

```python
import vetflow as vf


@vf.task(retries=2)
def extract(day: str) -> list[int]:
    return [12, 30, 7]


@vf.task
def total(extract: list[int]) -> int:
    return sum(extract)


sales = vf.Flow("sales", [extract, total])
```

`total` runs after `extract` because it has a parameter with that name. `day` is the name
of no task, so it is a parameter of the run.

```python
run = vf.run(sales, day="2026-12-01")
print(run.outputs["total"])
```

That is the whole setup. Values of any size that fits in memory can go from one task to
another, and for more than that give the path of a file, as [Large
files](etl/large-files.md) explains.

## Commands and dates

Airflow writes dates into the text of a command with templates. Here the command reads
them from variables, so nothing that a value contains can become part of the command.

```python
@vf.task
def month(interval_start: str) -> str:
    return interval_start[:7]


download = vf.shell("download", 'cp "source/$month.csv" "$month.csv"', reads=month)


@vf.task(depends_on=[download])
def count(month: str) -> int:
    with open(f"{month}.csv") as file:
        return len(file.readlines())


purge = vf.shell("purge", 'rm -f "$month.csv"', reads=month, depends_on=count)

trips = vf.Flow("trips", [month, download, count, purge])
trips.schedule("0 6 1 * *", tz="Europe/Madrid", interval=True)
```

With `interval=True` each run gets `interval_start` and `interval_end`, the time that it
covers. A date in another shape is a task of one line, and every command and function can
read it. These commands are for Linux and macOS. On Windows they run with `cmd`, which
writes the variable as `%month%` and has other programs, as [A shell
command](tasks.md#a-shell-command) explains.

## The past

`catchup=True` has no equal on purpose, since it can start a thousand runs the day
that somebody turns a flow on. You ask for the past when you want it, and only what is
missing runs.

```python
for done in vf.backfill(trips, "2026-01-01", "2026-03-31", every="1mo", parallel=3):
    print(done.start, done.state)
```

`vetflow backfill trips --from 2026-01-01 --to 2026-03-31 --every 1mo --parallel 3` does
the same while `vf.serve` has the flow. Either one, asked again, tries what failed
and leaves alone what succeeded. After an outage the schedule itself starts one run, for
the first interval that it missed.

## Branches

A branch in Airflow is a task that answers with the names of those to run. Here each task
says when it has to run.

```python
def is_large(extract: list[int]) -> bool:
    return sum(extract) > 1_000


def is_small(extract: list[int]) -> bool:
    return not is_large(extract)


@vf.task(depends_on=vf.when(is_large))
def call_the_manager(extract: list[int]) -> str:
    return f"{sum(extract)} need a signature"


@vf.task(depends_on=vf.when(is_small))
def file_it(extract: list[int]) -> str:
    return "filed"


orders = vf.Flow("orders", [extract, call_the_manager, file_it])
```

The task that does not run is `skipped`, and so is what comes after it. To join both
branches again, the next task depends on `vf.any_of(call_the_manager, file_it)`.

## Sensors

```python
from datetime import timedelta
from pathlib import Path


@vf.wait_until(every=30, timeout=timedelta(hours=6))
def arrived(day: str) -> str | None:
    file = Path("inbox") / f"{day}.csv"
    return str(file) if file.exists() else None


@vf.task
def load(arrived: str) -> int:
    return len(Path(arrived).read_text().splitlines())


inbox = vf.Flow("inbox", [arrived, load])
```

The function looks for whatever you want, a file, a row or the state of a job somewhere
else. While it waits no process and no slot is taken, as with a deferrable
sensor, and there is no trigger to write.

## When something fails

```python
@vf.task(run_if="any_failed")
def tell_operations(load: int | None) -> None:
    Path("operations.txt").write_text("the file of today could not be loaded")


def tell_the_team(report: vf.Report) -> None:
    Path("team.txt").write_text(f"{report.run_id} ended as {report.state}")


careful = vf.Flow("careful", [arrived, load, tell_operations], on_failure=tell_the_team)
```

`run_if="any_failed"` is `one_failed`, `"all_done"` is the same as there, and without it a task
needs all of those before it to succeed. A run fails when any of its tasks did, also when
one that always runs comes last, so the task that fails on purpose at the end of many DAGs
is not needed.

`on_failure` is called once for the run. [Hearing about a run](hooks.md) also has what to
do about one that never began or takes too long.

## A flow after another

```python
@vf.task
def rank() -> str:
    return "ranked"


ranking = vf.Flow("ranking", [rank])
ranking.schedule(after=vf.after(trips))
```

It starts when a run of `trips` succeeds, also when another process or a backfill made it. With
`count=3` it waits for three of them. A task reads what those runs returned with
[`ctx.output_of`](scheduler.md#schedules-without-a-cron).

## Services and passwords

There are no operators or hooks for each service. A task uses the library that the service
has for everybody, with a secret that vetflow reads when the task starts and never writes
down.

```python
@vf.task(secrets={"password": vf.secret.file("shop.password")})
def connect(password: vf.Secret) -> str:
    return f"connected with {len(password.expose())} characters"


shop = vf.Flow("shop", [connect])
```

What is not secret, such as an address, is a constant of your code, a variable of the
environment or a parameter of the run.

## Running it every day

```python
def main() -> None:
    vf.serve([sales, trips, ranking, orders, careful])
```

`vf.serve` starts what is due and goes on with what was left halfway, and [the
supervisor](supervisor.md) keeps it running after a restart of the machine. `vetflow
status` says [how everything is doing](cli.md#how-everything-is-doing), and `vetflow ui`
shows the same on a web page.

## The same pipelines in both

Three pipelines that follow public DAGs are written for both, with the same functions and the
same files, and give the same results.

| | vetflow | Airflow 3.4 |
| --- | ---: | ---: |
| A daily load of a warehouse, one run | 3.7 s | 7.8 s |
| The same, from killing everything halfway until it ends | 3 s | 311 s |
| Twenty runs, from the arrival of the files they wait for | 5.1 s | 10.1 s |
| Memory while those twenty wait | 33 MB | 1.8 GB |
| Loading 23 months of the past, three at once | 9.7 s | 51.9 s |
| Lines of the three pipelines, without the functions they share | 92 | 122 |

vetflow kept its state in SQLite and Airflow in Postgres, both on one machine, each with the
settings it comes with. The code, the conditions and the cases where the difference has a
reason are in the [benchmarks](https://github.com/ptylabs/vetflow/tree/main/benchmarks#a-whole-pipeline).

After a crash, vetflow goes on at once only on the same Linux or macOS machine. On another
machine, in another container or on Windows it first waits 30 seconds.

## What has no equal here

- **A web page to start and change runs.** `vetflow ui` only reads. Runs are started,
  cancelled and retried with the command line, also [from another machine](remote.md), or
  from your code.
- **Users and permissions on that page.** The store belongs to whoever owns the file, and
  [other machines](remote.md) get a role for each key.
- **Ready-made connections** to hundreds of services, with their operators and hooks. If
  what you value is not writing that code, stay with Airflow.
- **`depends_on_past`.** A backfill goes one run at a time unless you say otherwise, and a
  run that fails does not stop the ones that follow it.
- **Executors for Celery and Kubernetes.** Tasks run in the process that serves the flow,
  and [on other machines](workers.md) as an experiment.
- **Priorities between tasks.** Whoever waits for a [pool](tasks.md#limits-shared-between-runs)
  gets a place in order.
