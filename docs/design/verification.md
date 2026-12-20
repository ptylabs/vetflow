# Verification

> Partly built. Verifiers and the `retry`, `repair` and `abort` policies work
> from Rust and Python, and so do `vf.check`, `vf.schema`, `vf.judge` and
> `Task::schema`, as [Failures and retries](../failures.md) shows. Approvals
> and `escalate` are still planned, tracked in milestone 2 of the
> [roadmap](../architecture.md#roadmap).

Without verifiers, a task that returns without raising ends as `done`.
Verification adds a second step, in which one or more verifiers look at the output before it
counts, and a policy that decides what happens when they reject it. This is
the feature that makes vetflow suited to steps whose output cannot be trusted
blindly, such as a summary written by a language model.

## Verifiers

```python
@vf.task(
    verify=[
        vf.schema(),                                # structure
        vf.check(lambda s: len(s.text) < 2000),     # assertion
        vf.judge("Does it cite only the source?"),  # LLM judge
        vf.approve(by="ops"),                       # human gate
    ],
    on_reject=vf.repair(2),
)
def summarize(docs: list[Doc]) -> Summary: ...
```

A schema checks the structure, an assertion is any function that returns true
or false, a judge asks a language model a yes or no question about the output,
and an approval waits for a person. They run in order, and the first rejection
stops the rest.

What a verifier is, how its verdict and feedback are stored and what each
policy does belong to the engine, in Rust. The judges that call a model
provider are written in Python on top of it, since that is where the
providers' own libraries are. From Rust, a judge is a verifier like any other,
written with whatever HTTP client the program already uses.

## Failure policies

- `vf.retry(n)` runs the task again unchanged.
- `vf.repair(n)` runs it again with the verifier's feedback as an extra input,
  so an agent can correct its own output.
- `vf.escalate()` pauses the run until a person decides.
- `vf.abort()` fails the run.

## New states

Two task states come with it. `verified` means the task finished and every
verifier passed, and `waiting` means the task is paused for a person, at an
approval gate or after `escalate`. A dependency can then ask for the verified
output with `depends_on=vf.verified(a)`, and the command line gains
`vetflow approve <run>/<task>` and `vetflow reject <run>/<task> --reason "..."`.

Until then, a task can do this by hand, with a writer and a reviewer inside
the same task and the objections fed back to the writer, as
[Language model steps](../etl/llm.md) shows. It works, but the
cost of the rejected drafts and the objections themselves are invisible to
vetflow, which is the gap this design closes.
