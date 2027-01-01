# Running a run again without its calls

A run keeps what the outside world answered to each of its
[steps](steps.md) and [judges](verification.md). That is enough to run it
again without a network, a key or a bill. It helps to find out why an agent did
what it did, and to try a change in the code against a run that really happened.

```python
report = vf.replay(flow, "01M9WETP3WQCHG77GEWZ7BTWYS")
```

```rust
let report = engine.replay(&flow, run_id, Replay::new()).await?;
```

```sh
vetflow replay 01M9WETP
```

It also works with a run of another machine, once `vetflow pull` has [brought it
here](pull.md).

A replay is a new run with the parameters of the old one, which has to be
finished. The code of its tasks runs, and every step gets the answer it got
then. `vetflow show` says which run it replays.

The command only creates the run, because it does not have the code. The
daemon that has the flow executes it, as it does after `vetflow retry`. Without
a daemon, use `vf.replay`, or `vf.resume` with the id that the command prints.

## When the code changed

A step that makes the same call gets its answer, wherever it is in the code now.
The first call that the old run did not make fails its task and stops the
replay, and the reason names it.

```text
agent failed: step `write` made a call that run 01M9WETP3WQCHG77GEWZ7BTWYS did not make, with another request
```

It stops even when the task catches the error, so a replay that succeeds made
no other call. To go on from there, allow new calls with `live=True`, `--live`
or `Replay::new().live()`. The calls that are the same still get their old
answer, and only the others are made and paid for. Their answers are stored in
the new run, which can be replayed in turn.

A call that failed in the old run, and was never answered, fails again with the
same error. With live calls it is made.

## Starting from a task

To work on one task of a long flow, start from it. Only that task and those that
depend on it run, and the others keep the state and the output they had.

```python
report = vf.replay(flow, run_id, start="summary")
```

```sh
vetflow replay 01M9WETP --from summary
```

In Rust it is `Replay::new().from("summary")`. The task has to be one of the
flow itself. An instance, or a task of an inner flow, is replayed with the task
it belongs to.

To do this with many runs at once and compare them, use [a trial](trial.md).

## What is not the same

- What a task does outside its steps happens again. A task that writes to a
  database without a step writes again, so start after it or point it somewhere
  else.
- A request that has the run id, the date or something random in it is another
  request each time, and the replay stops there. Leave them out of `request`.
- No secret is read unless live calls are allowed. The tasks get `[redacted]` in
  place of each one, which is also what the store has, so a request with a secret
  in it is still the same.
- A task that waited for a person waits again. The decision was about another
  output, and the history does not say that someone approved what they did not
  see.
- The [cache](cache.md) is only used for the tasks that took their output from
  it in the old run, and a replay stores nothing in it.
- A replay does not count as an unfinished run for the
  [schedules](scheduler.md) of its flow, nor as the last run for
  [`vf.changed`](conditions.md).

A run that was shredded cannot be replayed, and one that was pruned is gone.
