# Failures and retries

Pipelines fail for reasons outside their code more often than inside it. An
API answers `429 Too Many Requests`, a connection drops, a file is still
being written. vetflow treats a failure as one attempt that went wrong, and
lets each task say how many more attempts it deserves and how long it may
take.

## What counts as a failure

An attempt fails when the task

- raises an exception in Python, or returns an error in Rust
- returns a value that does not match its return type hint
- takes longer than its `timeout`
- raises `vf.Fatal`, which is not retried
- needs a call that its [budget](budgets.md) has no room for, which is not retried
- panics, in Rust
- needs a secret that cannot be read

The error is recorded with the attempt. In Python it is the type of the
exception and its message, as in `ConnectionError: 429 Too Many Requests`. A
timeout reads `timed out after 30s`, and a panic reads `panicked`.

## Retries

```python
@vf.task(retries=3, retry_delay=5, timeout=30)
def fetch(city: str) -> dict:
    return get_json(f"https://api.example.org/weather/{city}")
```

```rust
Task::new("fetch", |ctx| async move { /* ... */ })
    .retries(3)
    .retry_delay(Duration::from_secs(5))
    .timeout(Duration::from_secs(30))
```

`retries` is the number of attempts after the first, so `retries=3` allows
four attempts in total. Between two attempts the task waits. The first wait
is `retry_delay`, 200 ms unless set, and each failure after that doubles it,
up to 256 times the first wait. Here the task waits 5 s, then 10 s, then
20 s. During that wait the task is `pending` and the rest of the run carries
on.

The default suits failures that clear up at once, such as a dropped
connection. A source that answers with a rate limit or restarts for a minute
needs a longer first wait, or every attempt fails the same way within a
couple of seconds. When the source says how long to wait, a task can
[pass that on](tasks.md#limits-shared-between-runs) with `vf.RetryAfter`.

Some errors come back however many times one tries, such as a wrong key or a page that
does not exist. Raise `vf.Fatal` for those, or a class of your own that inherits from
it, and the task fails at once with its retries unused. In Rust it is
`TaskError::fatal(message)`.

```python
if answer.status_code == 404:
    raise vf.Fatal(f"there is no station {station}")
```

A `timeout` is in seconds or a `timedelta` in Python, as `retry_delay` is, and a
`Duration` in Rust. It applies to each attempt on its own. When it runs out, the attempt fails and the task
moves on to its next attempt or to `failed`. A Python function cannot be
stopped halfway, so it keeps running in the background until it returns, and
its result is thrown away. It does not keep the script from exiting, since it
runs on a daemon thread that ends with the process. A task that may hang should therefore also put a
timeout on the calls it makes, such as the `timeout` of an HTTP client.

## When a task has no attempts left

The task becomes `failed`, and every task that depends on it, directly or
further down, becomes `skipped`. Tasks on other branches of the flow carry on
and finish. When nothing else can run, the run ends as `failed`, and the
outputs of the tasks that did finish stay stored.

```text
extract  done
clean    failed    ValueError: bad row 7
load     skipped
report   skipped
archive  done
```

## Tasks that run after a failure

Some tasks have to run however their dependencies ended, such as removing a
temporary folder or sending a message that the run failed. `run_if` says when
a task runs.

| `run_if` | Rust | The task runs when its dependencies |
| --- | --- | --- |
| `"all_succeeded"` (default) | `RunIf::AllSucceeded` | all succeeded |
| `"all_done"` | `RunIf::AllDone` | all ended, whatever the result |
| `"any_failed"` | `RunIf::AnyFailed` | all ended and at least one did not succeed |

A dependency that did not succeed is one that failed, was skipped or was
cancelled. An `"any_failed"` task whose dependencies all succeeded is
skipped.

```python
@vf.task(run_if="all_done")
def cleanup(download: str | None, failures: vf.Failures) -> None:
    if download:
        Path(download).unlink(missing_ok=True)


@vf.task(depends_on=[load], run_if="any_failed")
def alert(failures: vf.Failures) -> None:
    send_message(f"the import failed: {failures}")
```

An input from a dependency that did not succeed is `None`, so its type has to
allow it. A parameter annotated with `vf.Failures` receives the dependencies
that did not succeed, each with its state and the reason, such as
`{"load": "failed: OSError: disk full"}`, and it is empty when they all
succeeded. In Rust the task reads the same map in `ctx.failures`. Without a
`run_if` it only has the failures that a
[mapped task tolerated](tasks.md#one-task-per-element-of-a-list).

The run still ends as `failed` or `cancelled` when a dependency did, even if
the cleanup succeeds. When `vetflow retry` runs a failed task again, the
tasks with a `run_if` that depend on it run again too, with what happened the
second time, so an alert that ran after the first failure is skipped once the
retry succeeds.

## Seeing what went wrong

Every failed attempt is written to the log, as a warning when the task will
try again and as an error when it has none left. A run that ends well still
shows what went wrong on the way, which matters for an API that fails one
call in ten.

```text
WARN task failed, trying again run=01M9VZ... task=news attempt=1 retry_in=200ms error=ConnectionError: 429 Too Many Requests
```

`vf.serve` and a Rust program with a `tracing` subscriber print these lines
to stderr, which ends up in the service journal when the project runs under
the [supervisor](supervisor.md). The history of the task keeps the same
errors, each one in the reason of the transition the retry policy wrote.

```sh
vetflow task 01M9VZ/news
```

## Fixing it and carrying on

A run that failed is not lost. Once the cause is fixed, ask for the task to
run again, and continue the run.

```sh
vetflow retry 01M9VZ/clean
```

```python
vf.resume(flow, "01M9VZ...")
```

`vetflow retry` puts the failed task and the tasks skipped because of it back
to `pending`, with all their retries again, and reopens the run. `vf.resume`
then runs only those tasks, and the ones that were done keep their outputs.
When the flow is served by a daemon, there is nothing else to do, because the
daemon continues reopened runs on its own.

A crash is different from a failure. When the process dies in the middle of
an attempt, that attempt does not count as a failure, and the task keeps the
retries it had left when the run is continued. [Crashes and resume](durability.md)
explains how, and what happens when the task itself brings the process down.

## Checking an output before it counts

A task can return without an error and still be wrong. Verifiers check each
output before it counts, and a rejection has its own policies, `retry`,
`repair` and `abort`, with limits apart from `retries`.
[Checking outputs](verification.md) covers them.

## Writing tasks that retry well

A retried task runs again from its first line, so it must be safe to repeat.
Reading is always safe. Writing needs some care, such as an upsert instead of
an insert, or a file written under a temporary name and renamed at the end.
[Load](etl/load.md) in the ETL guide goes through the usual cases.

Keep each task to one thing that can fail. A task that downloads four feeds
and fails on the third repeats all four on every attempt, while four tasks
repeat only the one that failed. The same applies to the cost of a retry, as
a task that calls a language model and then fails on a database write pays
for the call again.
