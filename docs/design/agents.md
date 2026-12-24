# Agents and budgets

> The journal and the budgets are built, see
> [Calls that are not repeated](../steps.md) and
> [Limiting what a run spends](../budgets.md). Replay is not yet. Tracked in milestone 4 of the
> [roadmap](../architecture.md#roadmap).

A task that drives a language model can loop, call tools and spend money in
ways its author did not plan. These designs put limits around it and keep a
record of what it did.

## The journal and replay

Every language model call, tool call and external effect that a task makes in a
step is written to the run journal with its cost. Budgets are checked
against it, and `vetflow replay <run> [--from <task>]` will execute a run again
with the recorded responses, which makes an agent's run repeatable for
debugging and tests.
