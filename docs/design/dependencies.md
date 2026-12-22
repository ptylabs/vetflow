# Richer dependencies

> Not built yet. Tracked in milestone 3 of the
> [roadmap](../architecture.md#roadmap).

Today a task runs when every task it depends on is `done`, and a task whose
dependency failed is `skipped`. These designs let a flow say more than that.

## Conditional dependencies

| Form | Runs when |
| --- | --- |
| `depends_on=vf.verified(a)` | `a` passed all its verifiers |
| `depends_on=vf.changed(a)` | `a`'s output differs from the last run |
| `depends_on=vf.when(a.ok & (a.out.rows > 0))` | the condition is true |
| `depends_on=vf.any_of(a, b)` | the first of them finished |

A task whose condition is false is `skipped`, and so is everything that
depends only on it. Tasks that run after their dependencies fail, for clean-up
or alerts, are discussed in
[#58](https://github.com/ptylabs/vetflow/issues/58).

## Dynamic tasks

A task can emit new tasks while it runs. They are stored, cached, verified and
replayed like static ones.

```python
@vf.task
def plan(goal: str, ctx: vf.Context) -> None:
    for step in agent.plan(goal):
        ctx.spawn(do_step, step)
```

A simpler form works today, a task that runs
[once per element of a list](../tasks.md#one-task-per-element-of-a-list). What
is left of retries per element, for items too small to be tasks, is tracked in
[#24](https://github.com/ptylabs/vetflow/issues/24).

## Types checked before the run

Data passes between tasks as JSON. In Python every input and output is
checked against its type hint when the task runs. Checking that the output
type of one task matches the input type of the next before the run starts is
tracked in [#33](https://github.com/ptylabs/vetflow/issues/33).
