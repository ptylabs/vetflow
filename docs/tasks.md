# Tasks

A task is the unit vetflow schedules, caches, verifies and records. This page
describes the module level: how a task is declared and what it can execute.

## Declaring a task

In Python, a task is a decorated function. Type hints are the contract: inputs
and outputs are validated and serialised from them.

```python
import vetflow as vf

@vf.task
def clean(rows: list[Row]) -> list[Row]:
    return [r for r in rows if r.valid]
```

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
source)` and reads it with `ctx.secret(name)`. How secrets are kept out of
the store and the logs is described in [Security](security.md#1-secrets).

## Options

| Option | Meaning |
| --- | --- |
| `cache` | Reuse a stored result when the cache key matches. |
| `retries`, `timeout` | Retry on error; fail after a time limit. |
| `verify` | Verifiers that must pass before the task counts as done. |
| `on_fail` | What to do when a verifier fails (see below). |
| `budget` | Limits on tokens, cost, wall time and steps. |
| `runner` | Where the task executes (see below). |
| `secrets`, `allow`, `labels` | Secrets, granted network and files, data labels; see [Security](security.md). |
| `depends_on` | Extra dependencies; see [Scheduler](scheduler.md). |

## Cache key

`hash(task code + input values + options + runner)`. If nothing changed, the
stored output is returned without executing. Changing one task invalidates only
that task and the ones downstream of it.

## Verification

A task that ran ends as `done` (it declares no verifiers), `verified` (every
verifier passed) or `failed` (an error or a rejected check that its policy
could not fix). The full list of states is in
[Scheduler](scheduler.md#task-states).

```python
@vf.task(
    verify=[
        vf.schema(Summary),                         # structure
        vf.check(lambda s: len(s.text) < 2000),     # assertion
        vf.judge("Does it cite only the source?"),  # LLM judge
        vf.approve(by="ops"),                       # human gate
    ],
    on_fail=vf.repair(max_attempts=2),
)
def summarize(docs: list[Doc]) -> Summary: ...
```

Failure policies:

- `vf.retry(n)` runs the task again unchanged.
- `vf.repair(n)` runs it again with the verifier's feedback as an extra input,
  so an agent can correct its own output.
- `vf.escalate()` pauses the run until a human decides.
- `vf.abort()` fails the run.

## Runners

| Runner | Runs | Use |
| --- | --- | --- |
| `inline` (default) | The Python or Rust function, in process | Most tasks |
| `process` | Any executable; JSON messages over an authenticated channel | Shell, Node, Go, legacy scripts |
| `wasm` (later) | A WebAssembly component, sandboxed | Untrusted or agent-generated code |
| `container` (later) | An OCI image | Heavy or isolated environments |

```python
notify = vf.process("notify", cmd=["node", "notify.js"], depends_on=[publish])
```

## Dynamic tasks

A task can emit new tasks while it runs. They are stored, cached, verified and
replayed like static ones.

```python
@vf.task
def plan(goal: str, ctx: vf.Context) -> None:
    for step in agent.plan(goal):
        ctx.spawn(do_step, step)
```

## Budgets and the journal

Every LLM call, tool call and external effect inside a task is written to the
run journal with its cost. Budgets are checked against it, and
`vetflow replay` uses it to re-execute a run with the recorded responses.
