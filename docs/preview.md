# Seeing the calls before they are made

A prompt is put together while the flow runs, from files, answers of earlier calls and
outputs of other tasks. So nobody sees what the model is really going to read until the
call has been made and paid for.

A preview runs the flow with its real data and stops right before each call. It shows
what would be sent, and nothing is sent until you say so.

```python
import vetflow as vf


def ask(prompt: str) -> str:
    return f"[answer to {len(prompt)} letters]"  # your call to a model


@vf.task
def notes() -> list[str]:
    return ["the pump is noisy", "the valve leaks"]


@vf.task(budget=vf.budget(steps=3))
def report(notes: list[str], ctx: vf.Context) -> str:
    draft = ctx.step("draft", ask, request="Sum up these notes.\n" + "\n".join(notes))
    return ctx.step("title", ask, request=f"Give a title to this.\n{draft}")


flow = vf.Flow("maintenance", [notes, report])

preview = vf.preview(flow)
print(preview)
```

```text
report calls draft
  used of the budget of report, 0 of 3 steps
  Sum up these notes.
  the pump is noisy
  the valve leaks

run 01MB9CQ3V6N0J7M1W2Y3Z4A5B6 paused
```

The second call is not there, because it needs the answer of the first. vetflow never
makes an answer up. When the request looks right, go on, and that call is made for real.

```python
preview = preview.go_on()
print(preview)
```

Now it shows what came back, how long it took and the tokens and the cost if the step
[records them](steps.md#seeing-what-a-task-did), and then the next call. An answer that
does not match the `returns` of its step shows up as a call that failed, with the reason.

When you have seen enough, `preview.finish()` runs the rest without stopping and returns
the report, as `vf.run` does.

## Choosing the calls

`preview.calls` has the calls it stopped before, each with its `task`, `step`, `request`,
`returns` and `budgets`. There can be several, because tasks that do not depend on each
other go on until their own calls, as do the instances of a
[mapped task](tasks.md#one-task-per-element-of-a-list). To try one before paying for a
hundred, pass it to `go_on`.

```python
preview = preview.go_on(preview.calls[0])
```

The calls of a [judge](verification.md) are shown too, with names such as `judge/ask`.

Only the calls that were shown are made. If the request is another one by then, because
you changed the prompt or a file, it is not sent, and you see it as it is now. A call
that failed, or that is made again after a rejection, is also shown again.

## In Rust

```rust
let preview = engine.preview(&flow, json!({})).await?;
for call in &preview.calls {
    println!("{} sends {}", call.task, call.request);
}
let run_id = &preview.report.run_id;
let next = engine.preview_on(&flow, run_id, &preview.calls).await?;
let report = engine.preview_rest(&flow, run_id).await?;
```

## What to keep in mind

- It only stops at what goes through [a step](steps.md). A task that writes to a database
  by itself writes in a preview too, and it does so again each time that the preview goes
  on, since its code starts from the first line.
- It shows the request of the step, which the function of the step receives. If the
  function adds something else before sending it, the preview cannot know.
- Secrets are replaced with `[redacted]`.
- The run is an ordinary one, in the same [store](store.md), and it is `paused` while it
  waits for you. No daemon goes on with it. One that you leave there counts as unfinished,
  so a [schedule](scheduler.md) that does not allow two runs at once starts none
  meanwhile. End it with `vetflow cancel <run>`, or give the preview a store of its own
  with `store=`.
- A task for [another machine](workers.md) cannot run in a preview.
- It does not wait for a person or an event. It goes on from there when they have decided
  and you call `go_on`.
