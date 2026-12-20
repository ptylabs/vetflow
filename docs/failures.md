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
couple of seconds. Every exception is retried the same way, so there is no way yet to tell
vetflow that an error is permanent and not worth another attempt.

A `timeout` is in seconds in Python and a `Duration` in Rust, and applies to
each attempt on its own. When it runs out, the attempt fails and the task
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
succeeded. In Rust the task reads the same map in `ctx.failures`.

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
explains how.

## Checking an output before it counts

A task can return without an error and still be wrong, as a summary written
by a language model often is. A verifier looks at each output before the
tasks after it can use it, and a policy decides what a rejection does.

```rust
Task::new("summary", |ctx| async move { write_summary(&ctx).await })
    .after(["source"])
    .verify("short enough", |check| async move {
        let words = check.output.as_str().unwrap_or("").split_whitespace().count();
        Ok(if words <= 200 {
            Verdict::Pass
        } else {
            Verdict::Reject(format!("{words} words, the limit is 200"))
        })
    })
    .on_reject(OnReject::Repair(2))
```

A verifier receives the output together with the inputs and params it was
made from, so it can compare a summary with its source. Verifiers run in the
order they are added and the first rejection stops the rest, and each one of
a task needs its own name, since its verdicts are stored under it. Once they all
pass, the task becomes `verified`. The task is `done` while they check it,
and the tasks after it wait.

A rejection is handled by the task's policy.

- `OnReject::Retry(n)` runs the task again unchanged, up to `n` more times.
- `OnReject::Repair(n)` runs it again with the reason for every earlier
  rejection in `ctx.feedback`, up to `n` more times, so a model can correct
  its own draft.
- `OnReject::Abort` fails the whole run at once and cancels everything else.

With the `schema` feature, `.schema(&schema)` adds a verifier named `schema`
that checks each output against a JSON Schema, written with `json!` or made
by a crate such as `schemars`. Its feedback lists every mismatch, one per
line, so `OnReject::Repair` can send them back to a model that left a field
out. A schema that is not valid fails when the task is declared.

```rust
let schema = json!({
    "type": "object",
    "properties": {"title": {"type": "string"}},
    "required": ["title"],
});
Task::new("summary", |ctx| async move { write_summary(&ctx).await })
    .schema(&schema)?
    .on_reject(OnReject::Repair(2))
```

Without a policy the first rejection fails the task. Rejections and errors
count against separate limits, so `retries` still covers errors. An error
inside a verifier, such as a provider that does not answer, counts as an error
of the attempt, and the body runs again on the retry.

Every verdict is stored with the verifier's name, its feedback and how long it
took. A verifier that calls a language model can also store what the call
used, with `check.record_usage(Usage { input_tokens, output_tokens, cost })`,
where `cost` is `None` unless the verifier knows the prices. A crash while the verifiers run only repeats the verifiers, because the
output is already stored. A cached task reuses an output only if the same
verifiers passed it.

From Python, verifiers go in `verify` and the policy in `on_reject`, as
`vf.retry(n)`, `vf.repair(n)` or `vf.abort()`. `vf.check` turns any function
that returns `True` or `False` into a verifier, and the function receives the
output as the task's return hint describes it. Under `vf.repair`, a parameter
annotated with `vf.Feedback` receives the reason for every earlier rejection.

```python
import vetflow as vf


def short_enough(summary: str) -> bool:
    return len(summary.split()) <= 200


@vf.task(
    verify=[vf.check(short_enough, "more than 200 words")],
    on_reject=vf.repair(2),
)
def summary(source: str, feedback: vf.Feedback) -> str:
    return write_summary(source, objections=feedback)
```

A verifier is stored under the name of its function, or `check` for a
lambda, and `name=` gives it another one. Changing a check also changes the
task's cache key, as changing the task does.

`vf.schema()` checks the output against the task's return hint, or against
the type it is given, as in `vf.schema(Summary)`. Without it, an output that
breaks the return hint fails the task as an error. With it, that output is a
rejection, and its feedback lists every mismatch, one per line, so
`vf.repair` can send them back to a model that left a field out. It has to
come first in `verify`, since the checks after it receive the output already
typed.

```python
@vf.task(verify=[vf.schema()], on_reject=vf.repair(2))
def extract(page: str, feedback: vf.Feedback) -> Invoice:
    return ask_model(page, objections=feedback)
```

`vf.judge` asks a language model a yes or no question about the output. A no
is a rejection, and the model's reason is its feedback. The model sees the
output and the outputs of the tasks named in `sees`, which the task has to run
after, and nothing else. Each verdict stores the tokens the call used, and its
cost when the model was given `price`, the cost of a million input tokens and
of a million output tokens.

```python
claude = vf.anthropic("claude-haiku-4-5", price=(1.0, 5.0))


@vf.task(
    verify=[vf.judge("Does it use only figures from the source?", claude, sees=["source"])],
    on_reject=vf.repair(2),
)
def summary(source: dict, feedback: vf.Feedback) -> str:
    return write_summary(source, objections=feedback)
```

`vf.anthropic(model)` reads its key from `ANTHROPIC_API_KEY` and
`vf.openai(model)` from `OPENAI_API_KEY`, and `api_key=` takes any secret
source, such as `vf.secret.file("~/.keys/anthropic")`. With `base_url`,
`vf.openai` talks to any server compatible with the OpenAI API, such as a
local Ollama at `http://localhost:11434/v1`, and needs no key. The server has
to support structured output with a JSON schema. A judge is stored as `judge`
unless `name=` says otherwise, and two judges on one task need different
names. Changing the question, the model or `sees` changes the task's cache
key. An answer that is not a verdict, or a provider that fails, is an error
of the attempt, so `retries` covers it.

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
