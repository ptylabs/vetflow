# Hearing about a run that ended or waits

A run that fails at three in the morning should not wait for someone to look. A
flow can call a function when one of its runs ends, whether it was started from
your program, by a schedule or from a terminal.

```python
def tell(report: vf.Report) -> None:
    failed = [name for name, state in report.tasks.items() if state == "failed"]
    send_mail("ops@example.org", f"{report.run_id} failed at {', '.join(failed)}")

flow = vf.Flow("etl", [extract, load], on_failure=tell)
```

`on_failure` is called when a run ends as `failed` and `on_success` when it ends
as `succeeded`. They get the same `Report` that `vf.run` returns, and they can be
`async def` functions. A run that a person cancelled calls neither.

In Rust they are methods of the flow, and the hook returns a future.

```rust
let flow = Flow::new("etl")
    .task(load)
    .on_failure(|report| async move {
        send_mail(&format!("run {} failed", report.run_id)).await?;
        Ok(())
    });
```

## A run that waits for a person

A run that needs [an approval](verification.md#people-in-the-loop) stops as `waiting`,
and `on_waiting` is called then, so that whoever has to decide hears about it.
`report.asked` has the tasks that wait with who is expected to decide, as
`vf.approve` says. For an output that a verifier escalated without naming anyone it
is `None`.

```python
def ask(report: vf.Report) -> None:
    for task, who in report.asked.items():
        send_mail(who or "ops@example.org", f"approve it with: vetflow approve {report.run_id}/{task}")

flow = vf.Flow("news", [draft, publish], on_waiting=ask)
```

It is called once each time the run stops, which happens when nothing else in it can
go on, and not for a run that only waits for an event. In Rust it is
`Flow::on_waiting`.

## Slack, ntfy and other services

`vf.webhook` makes a hook that posts to an address, so most chat and alert
services need no code of their own. The address is a [secret](secrets.md), since
whoever knows it can usually write to the channel.

```python
flow = vf.Flow(
    "etl",
    [extract, load],
    on_failure=vf.webhook(vf.secret.env("ALERT_URL")),
)
```

It sends a small JSON object with what happened and none of the data. The reason
of a failure can quote the data that caused it, so it stays in the store, where
`vetflow show` prints it.

```json
{"run": "01M9WETP3WQCHG77GEWZ7BTWYS", "state": "failed", "failed": ["load"]}
```

For a run that waits it adds `asked`, such as `{"draft": "ana@example.org"}`.

Services that expect something else take it from `body`, a function that gets the
report. Slack reads the message from `text`, and Discord from `content`.

```python
def for_slack(report: vf.Report) -> dict[str, str]:
    return {"text": f"etl {report.state}, see `vetflow show {report.run_id}`"}

vf.webhook(vf.secret.env("SLACK_URL"), body=for_slack)
```

When `body` returns text it is sent as it is, which is what ntfy expects.

```python
vf.webhook(vf.secret.env("NTFY_URL"), body=lambda report: f"etl {report.state}")
```

Each request may take ten seconds. When the service does not answer, or answers
that it has a problem or too many requests, the webhook tries twice more.

The [policies on labelled data](labels.md) do not look at hooks. A `body` that puts
an output in the message sends it wherever the address says.

## What a hook cannot do

The run has already ended when its hook is called, so nothing that happens there
changes it. A hook that raises prints its traceback, or logs its error in Rust,
and one that takes more than a minute is left behind.

A hook is called once each time a run ends. A failed run that is retried and fails
again calls it again. A [replay](replay.md) calls none, since it is a person looking
at an old run, and neither does a flow that is a task of another flow.

If the process dies in the instant between the end of the run and the hook, the
hook is not called. When a message must never be lost, make it a task that runs
[after a failure](failures.md#tasks-that-run-after-a-failure), which a daemon finishes after a crash.
