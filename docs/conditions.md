# Tasks that run only sometimes

A task normally runs once every task it depends on has succeeded. Some should
do so only when there is something to do, or as soon as one of several sources
has answered. A task says so in `depends_on`, next to the tasks it depends on,
and the run decides when it gets there. In Rust each condition is a method of
`Task`.

A task that does not run is `skipped`, and so is everything that depends on it,
unless it has a [`run_if`](failures.md#tasks-that-run-after-a-failure). That is
not a failure, so the run still succeeds. `vetflow show` gives the reason of
each one, such as `` load skipped: `has_rows` is false ``.

## When something is true

`vf.when` takes a function that answers `True` or `False`. Its parameters are
named like the tasks whose outputs it reads, as in a task, and the task waits
for them even if it does not read them itself.

```python
def has_rows(extract: list[Row]) -> bool:
    return len(extract) > 0


@vf.task(depends_on=vf.when(has_rows))
def load(extract: list[Row]) -> None: ...
```

A lambda works too, and `name` says what to call it in the history, as in
`vf.when(lambda extract: len(extract) > 0, name="has_rows")`. A parameter
without a type hint gets the value as the task itself does.

In Rust the function gets all the inputs of the task and the parameters of the run
as JSON, and its name goes first.

```rust
Task::new("load", load)
    .after(["extract"])
    .when("has_rows", |inputs, _params| {
        Ok(inputs["extract"].as_array().is_some_and(|rows| !rows.is_empty()))
    })
```

A parameter that is not named like a task gets the parameter of the run with
that name, also as in a task. That is how something runs only on Mondays or only in
production.

```python
def is_monday(day: date) -> bool:
    return day.weekday() == 0


@vf.task(depends_on=[load, vf.when(is_monday)])
def weekly_report() -> str: ...
```

With several conditions all of them have to hold. An error in one fails the
task, because nobody knows whether it had to run. The function runs on the
scheduler and holds everything else back meanwhile, so it should only look at
the values it gets. If the answer needs a query or a request, put that in a
task of its own and test its output.

The answer is kept once the task starts. Later attempts and a resume after a
crash do not ask again, so a run never changes its mind halfway. It is asked
again when someone retries the task by hand.

## When an output changed

`vf.changed` skips the task when the output of one it depends on is the same as
the last time. It saves loading or summarising again what is already there.

```python
@vf.task(depends_on=vf.changed(extract))
def load(extract: list[Row]) -> None: ...
```

In Rust it is `.after_changed(["extract"])`.

It compares with the last run of the flow that succeeded with the same
parameters. A run that failed does not count, since it may have died before it
used the new output, and neither does a run for another city or another day.
The first time there is nothing to compare with, so the task runs, and the
same happens when the earlier runs were [pruned or shredded](store.md). With
several tasks, all of them have to have changed.

What counts is the output of that run, whether or not this task ran in it. If
another condition skipped the task on the day of the change and that run
succeeded, the next one finds the same output and skips it again.

This is not the [cache](cache.md). A cached task gives its stored output to
the tasks after it, which go on as if it had run. A task skipped here gives
nothing, and the tasks after it are skipped too.

## When one of several succeeded

`vf.any_of` starts the task as soon as one of the tasks in the list succeeds.

```python
@vf.task(depends_on=vf.any_of(mirror_a, mirror_b))
def read(mirror_a: bytes | None, mirror_b: bytes | None) -> int:
    return len(mirror_a or mirror_b or b"")
```

```rust
Task::new("read", |ctx| async move {
    let first: Option<Value> = ctx.input("mirror_a")?;
    let second: Option<Value> = ctx.input("mirror_b")?;
    Ok(first.or(second).unwrap_or_default())
})
.after_any(["mirror_a", "mirror_b"])
```

Those that have not succeeded by then arrive as `None`, and stay so for that
attempt even if they end while it runs. In Python their type has to allow it,
or the flow is refused. They are not cancelled. The run waits for them, and if
one fails the run ends as `failed` although the task that needed only one of
them succeeded. When none succeeds the task is skipped.

Such a task cannot have a `run_if`, since those rules wait for every
dependency to end.

## When the output was verified

A task with [verifiers](verification.md) or an approval does not succeed until
they accept its output, so whatever depends on it already waits for them.
`vf.verified` adds a guard for the reader and for later changes. It refuses to
run the flow when the task has nothing that checks it, for example because
someone removed its verifier.

```python
@vf.task(depends_on=vf.verified(summary))
def publish(summary: str) -> None: ...
```

In Rust it is `.after_verified(["summary"])`.

## With mapped and spawned tasks

A [mapped task](tasks.md#one-task-per-element-of-a-list) decides once, before
it makes its instances, and they all read the same inputs. A [spawned
one](tasks.md#tasks-that-add-tasks) cannot have conditions, because the task
that spawns it already decides.
