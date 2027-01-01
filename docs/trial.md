# Trying a change on earlier runs

You change a prompt, or the model, and it looks better in the two examples you try. What
did it do to the cases that were already right?

A trial answers that with the runs you already have. It runs one task again in each of
them, with the code as it is now, and says where the output got better and where it got
worse. What counts is what the [verifiers](verification.md) of the task say, or only
whether it failed when it has none.

```python
import vetflow as vf


def ask(prompt: str) -> str:
    # your call to a model, which here is careless with the long ones
    return prompt.upper() if "short" in prompt else prompt


@vf.task
def notes(topic: str) -> str:
    return f"the {topic} is noisy"


@vf.task(verify=[vf.check(str.isupper, "is a headline")])
def headline(notes: str, ctx: vf.Context) -> str:
    return ctx.step("ask", ask, request=f"{PROMPT} {notes}")


@vf.task
def publish(headline: str) -> None: ...  # nobody wants this to happen again


PROMPT = "A headline for"
flow = vf.Flow("news", [notes, headline, publish])

for topic in ["pump", "valve", "short pipe"]:
    vf.run(flow, topic=topic)

PROMPT = "A short headline for"
trial = vf.trial(flow, headline)
print(trial)
```

```text
3 runs tried from headline

              before       now
accepted           1         3
failed             2         0
rejected           2         0
tokens             0         0
cost               0         0
time           0.0 s     0.0 s

better, 2 runs
  01MB9BNXG22S3Y00M1GMQ88V74 -> 01MB9BP2T7E0M1V9C8K3R5N6QH
  01MB9BNXCDR5FFRXCZZ6SJ84QM -> 01MB9BP2T9X4J7S2D1F8W0G5ZB

worse, 0 runs
```

`notes` keeps what it returned in each run, and `publish` does not run. The lists pair
each earlier run with the new one that tried it, and `vetflow show` and `vetflow task`
tell what happened in either. In `trial.tried` each of them has its `before` and its
`now`, with the output, what it used and why it failed. `trial.better` and `trial.worse`
are the ones that changed sides.

## Which runs

It takes the last 20 that got to run the task, whether it went well or not. Ask for
another number with `last=100`, or for the ones you care about with `runs=[...]`.

Runs that were pruned are gone, and those that were shredded are left out.

## What it costs

A call whose request is the same as before takes the answer it got then, and the others
are made for real and paid for. To know how much that may be, look first.

```python
seen = vf.trial(flow, headline, last=100, only_look=True)
print(seen)
```

Nothing runs, and it shows what those runs used then. Then give the trial a limit, which
all its runs share.

```python
trial = vf.trial(flow, headline, last=100, budget=vf.budget(steps=200))
```

Once the [budget](budgets.md) is used up, no other run is tried and `trial.stopped` says
why. A run that it cut short does not count, since it says nothing about the change.

To see the request of one of the calls before making any, use
[a preview](preview.md).

## A model does not answer the same twice

So some runs change sides only by chance. To see how many, try the code before you change
it, with every call made again.

```python
by_chance = vf.trial(flow, headline, fresh=True)
```

If that moves as many runs as your change does, the change did nothing.

## In Rust

```rust
let trial = Trial::of("headline").last(100).budget(Budget::new().cost(2.0));
let seen = engine.look_at_trial(&flow, &trial)?;
let report = engine.trial(&flow, &trial).await?;
```

## What to keep in mind

- The earlier runs do not change. The new ones are [replays](replay.md), so no schedule,
  statistic or [cache](cache.md) counts them.
- What the task does outside [its steps](steps.md) happens again, in every run. The tasks
  after it only run with `with_the_rest=True`, and then whatever they write or send is
  written or sent again too.
- Nobody is asked to approve anything. An output that the verifiers accept and that would
  wait for a person counts as accepted.
- It is the code of today with the inputs of then. If a task before it has changed too,
  its old output is still the one used. Start from that one to try both, which needs
  `with_the_rest=True`.
- A trial that is stopped halfway leaves the runs it was on as `paused`, and nobody goes
  on with them. End them with `vetflow cancel <run>`.
