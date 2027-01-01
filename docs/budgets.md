# Limiting what a run spends

A task that lets a language model decide what to do next can go round in
circles, and each round costs money. A budget puts a limit on it, on one task
or on a whole run. Once the limit is reached no other call starts.

```python
@vf.task(retries=3, budget=vf.budget(cost=0.50, steps=20))
def research(question: str, ctx: vf.Context) -> Answer:
    def think(notes: list[str]) -> dict:
        reply = client.ask(notes)
        ctx.record_usage(reply.input_tokens, reply.output_tokens, reply.cost)
        return reply.json

    notes = [question]
    while True:
        reply = ctx.step("think", think, request=notes)
        if reply["done"]:
            return Answer(**reply["answer"])
        notes.append(reply["note"])


flow = vf.Flow("research", [research, report], budget=vf.budget(tokens=500_000))
```

```rust
let research = Task::new("research", |ctx| async move { /* ... */ })
    .retries(3)
    .budget(Budget::new().cost(0.50).steps(20));

let flow = Flow::new("research")
    .budget(Budget::new().tokens(500_000))
    .task(research)
    .task(report);
```

## What can be limited

| Limit | What it counts |
| --- | --- |
| `tokens` | The tokens that steps and judges record, input and output together. |
| `cost` | What those calls cost, in the currency they record it in. |
| `steps` | The calls made with `ctx.step` and those of judges, without those answered from an earlier attempt. |
| `seconds`, `time` in Rust | The time with an attempt of the task running. |

vetflow only knows about a call that goes through a [step](steps.md), and only
knows its tokens and its cost when the step records them with `record_usage`.
A call made outside a step is not counted and nothing stops it.

A budget in `cost` needs every call to say what it cost. When one records
tokens without a cost, no other call starts after it and the reason says so,
since the alternative is a limit that never arrives. A judge records a cost
when its model has a `price`.

The time does not include the waits between two attempts, the verifiers or a
person deciding whether to approve. Tasks that run at the same time use the
time of their flow once.

## All the attempts share it

The budget of a task covers every attempt in the run. Three retries with a
limit of 0.50 can spend 0.50 between them, and not 0.50 each. What was used is
in the store, so a run that is resumed after a crash goes on from there.

An answer that comes from an earlier attempt costs nothing. A retry that finds
all its answers stored can finish even when the budget is used up.

A [judge](verification.md) counts against the budget of the task it checks.
When a rejected output makes the task run again, the new calls and the new
verdict come out of the same budget.

Each instance of a task that runs [once per element of a
list](tasks.md#one-task-per-element-of-a-list) has the budget of the task for
itself. To limit all of them together, put a budget on the flow.

## When it is used up

The next step raises `vf.BudgetExceeded` in Python, and in Rust returns an
error whose `is_over_budget()` is true. If the task lets it pass, it fails with
a reason such as `the task used up its budget of 20 steps`, and it is not
retried. A time limit stops the attempt where it is, like a timeout.

A task can catch it and return what it has so far.

```python
@vf.task(budget=vf.budget(steps=20))
def sources(topic: str, ctx: vf.Context) -> list[str]:
    found = []
    try:
        for query in queries(topic):
            found += ctx.step("search", search, request=query)
    except vf.BudgetExceeded:
        vf.log(f"stopped with {len(found)} sources")
    return found
```

When the output goes to a judge, leave room for it, because a judge is not
asked once the tokens, the cost or the steps are used up, and the task fails. A `vf.check`
or a `vf.schema` calls nobody and still runs.

When the budget of a flow is used up, tasks that make no calls still run, so a
report of what was done can still be written. Nothing runs once its time is
used up.

Someone who runs `vetflow retry` on a task that used up its budget, while the
run goes on, gives it the whole budget again. The budget of the flow is not
renewed.

## A call can go past the limit

A call says what it used once it has been made. The last one can therefore go
past the limit, and so can several made at the same time. With a budget of
1,000 tokens and 900 used, a call for 400 is still made, and the total is
1,300. Limit the length of each answer too, with `max_tokens` or what your
provider calls it, so that the difference stays small.

The number of steps is exact, since it is known before each call.

## Seeing what is left

`vetflow show` has a line for each limit.

```text
BUDGET         LIMIT          USED    LEFT
the whole run  500000 tokens  41200   458800
research       0.5000 in cost 0.1236  0.3764
research       20 steps       9       11
```

With `--json` they are in `budgets`. The time of an attempt that is still
running, or whose process died, counts there up to the last step it stored.
