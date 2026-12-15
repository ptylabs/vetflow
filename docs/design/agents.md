# Agents and budgets

> Not built yet. Tracked in milestone 4 of the
> [roadmap](../architecture.md#roadmap).

A task that drives a language model can loop, call tools and spend money in
ways its author did not plan. These designs put limits around it and keep a
record of what it did.

## Budgets

A task declares limits on tokens, cost, wall time and steps.

```python
@vf.task(budget=vf.budget(usd=0.50, tokens=200_000, seconds=300, steps=20))
def research(question: str) -> Answer: ...
```

When a limit is reached the attempt stops, and its failure policy decides what
happens next, the same as for any other failure.

## The journal and replay

Every language model call, tool call and external effect inside a task is
written to the run journal with its cost. Budgets are checked against it, and
`vetflow replay <run> [--from <task>]` re-executes a run with the recorded
responses, which makes an agent's run repeatable for debugging and tests.

Until then, the cost of a model call has to be tracked by the task itself,
for example by adding it to a counter in a database or in Redis.
