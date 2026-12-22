# Richer dependencies

> Not built yet. Tracked in milestone 3 of the
> [roadmap](../architecture.md#roadmap).

Tasks that run [only sometimes](../conditions.md) and tasks made while the run
goes on, [one per element of a list](../tasks.md#one-task-per-element-of-a-list)
or [added by another task](../tasks.md#tasks-that-add-tasks), work today. This
is what is left.

## Types checked before the run

Data passes between tasks as JSON. In Python every input and output is
checked against its type hint when the task runs. Checking that the output
type of one task matches the input type of the next before the run starts is
tracked in [#33](https://github.com/ptylabs/vetflow/issues/33).
