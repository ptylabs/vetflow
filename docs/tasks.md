# Tasks

A task is the unit vetflow schedules, caches and records. This page describes
how a task is declared, what it receives and returns, and the options that
change how it runs.

## Declaring a task

In Python, a task is a decorated function, and a flow is a list of them. A
parameter named like another task of the flow receives that task's output and
makes it a dependency. Any other parameter comes from the run parameters
passed to `vf.run`, or keeps its default.

```python
import vetflow as vf

@dataclass
class Row:
    name: str
    valid: bool

@vf.task(cache=True)
def extract(path: str) -> list[Row]:
    return read_rows(path)

@vf.task
def clean(extract: list[Row]) -> list[Row]:
    return [r for r in extract if r.valid]

flow = vf.Flow("clean-rows", [extract, clean])
report = vf.run(flow, path="rows.csv")
```

Values travel between tasks as JSON, and type hints are the contract. With
pydantic, each input is checked against its hint and turned back into the
declared type, so `clean` gets `Row` objects and not dictionaries. Each output
is checked against the return hint before it is stored, and a mismatch fails
the task with a `TypeError` that says where. Without hints, a task takes and
returns plain JSON values.

A missing run parameter or an unknown dependency is an error before the run
starts. An exception inside a task fails that attempt with its type and
message, for example `ValueError: bad row 7`, and retries apply. Every failed
attempt is logged with its error, as a warning when the task will try again
and as an error when it has no retries left, so a run that ends well still
shows what went wrong on the way. `vf.run`
returns a report with the run id, the state of the run and of every task, and
the outputs. `vf.resume(flow, run_id)` continues a run that stopped halfway,
and Ctrl-C stops waiting and leaves the run ready to resume.

Task functions are synchronous for now, and each one runs on its own thread
while it holds the Python interpreter. Several tasks can wait on the network
at the same time, but pure Python computation runs one task at a time.

In Rust, a task is a named async closure registered on a flow. It reads the
outputs of its dependencies from the context and returns a JSON value:

```rust
let flow = Flow::new("etl")
    .task(Task::new("extract", |_| async { Ok(json!([4, 8, 15])) }))
    .task(
        Task::new("clean", |ctx| async move {
            let rows: Vec<i64> = ctx.input("extract")?;
            Ok(json!(rows.into_iter().filter(|r| *r > 5).collect::<Vec<_>>()))
        })
        .after(["extract"]),
    );
```

A task body must not block. While it runs synchronous work without reaching
an `await`, it holds a runtime thread, the other tasks of the run wait, and the
lease that marks the run as alive is renewed late. Heavy synchronous work, such
as parsing a large file or compressing data, goes through `ctx.blocking`, which
runs it on a thread meant for blocking and turns a panic into a task error:

```rust
Task::new("parse", |ctx| async move {
    let bytes: Vec<u8> = ctx.input("download")?;
    let rows = ctx.blocking(move || parse_csv(&bytes)).await?;
    Ok(json!(rows))
})
```

Blocking code cannot be interrupted. On a timeout or a cancel the task ends
straight away, but the thread keeps running until the closure returns. A long
closure can take a clone of `ctx.cancel` and stop early when
`is_cancelled()` turns true.

A task that needs a key or a password declares it with `.secret(name,
source)` and reads it with `ctx.secret(name)`. In Python it is
`@vf.task(secrets={"api_key": vf.secret.env("API_KEY")})`, and the task gets a
`vf.Secret` in its `api_key` parameter. How secrets are kept out of the store
and the logs is described in [Security](security.md#1-secrets).

## Options

| Option | Meaning |
| --- | --- |
| `name` | The task's name, the function's name unless set. |
| `cache` | Reuse a stored result when the cache key matches. |
| `retries`, `retry_delay`, `timeout` | Retry on error, waiting `retry_delay` seconds before the first retry (0.2 unless set) and twice as long after each further failure, and fail after a time limit. |
| `version` | Replaces the hash of the code in the cache key. |
| `secrets` | Keys and passwords the task receives; see [Security](security.md). |
| `depends_on` | Tasks that must finish first without passing their output. |

Verifiers, budgets and runners other than the in-process one are designed but
not built, and are described in [Design and roadmap](design/README.md).

## Projects

Every flow belongs to a project, so several projects can share one store
without mixing their runs. `vetflow runs` shows the project of each run and
`--project` filters by it, and two projects never share cached outputs, even
when both have a flow called `etl`.

In Python the project is the `name` in the nearest `pyproject.toml` above the
file that creates the flow, and `vf.Flow("etl", tasks, project="weather")`
sets it by hand. In Rust it is the name of the running program, and
`Flow::new("etl").in_project(env!("CARGO_PKG_NAME"))` names it after the crate
instead.

## Cache key

`hash(project + flow + task code + input values + options + runner)`. If
nothing changed, the stored output is returned without executing. Changing one
task invalidates only that task and the ones downstream of it.

In Python the task code is a hash of the function's source, so editing a task
runs it again. The helpers it calls are not part of that hash, and
`@vf.task(version="2")` replaces it when one of them changes. Rust closures
cannot be hashed, so in Rust the version is set by hand with `.version(...)`.
