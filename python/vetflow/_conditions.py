"""What ``depends_on`` takes besides plain tasks, for tasks that run only
sometimes. The engine in Rust decides when each one holds.
"""

from __future__ import annotations

import inspect
from collections.abc import Callable
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from vetflow._flow import Task


class Condition:
    """Something that has to hold for a task to run. Made with ``vf.when``,
    ``vf.changed``, ``vf.any_of`` or ``vf.verified``.
    """

    __module__ = "vetflow"

    def __init__(
        self,
        kind: Literal["when", "changed", "any_of", "verified"],
        name: str,
        tasks: list[str],
        test: Callable[..., bool] | None = None,
    ) -> None:
        self.kind = kind
        self.name = name
        # The tasks it is about. For ``vf.when``, the parameters of ``test``, which
        # are tasks or parameters of the run.
        self.tasks = tasks
        self.test = test

    def __repr__(self) -> str:
        return f"<vetflow condition {self.name}>"


def when(test: Callable[..., bool], *, name: str | None = None) -> Condition:
    """Runs the task only if ``test`` returns ``True``, and skips it otherwise.

    The parameters of ``test`` are named like the tasks whose outputs it reads,
    and the task runs after them. The others are parameters of the run. Each one
    arrives as its type hint says, or as the task's own parameter with that name
    has it. ``name`` is what the history shows, the function's name unless given,
    or ``when`` for a lambda. An error in ``test`` fails the task.

    Limit: it runs on the scheduler, so it must not do slow work.
    """
    if inspect.iscoroutinefunction(test):
        raise TypeError("vf.when takes a plain function, not an async one")
    if name is None:
        name = "when" if test.__name__ == "<lambda>" else test.__name__
    return Condition("when", name, list(inspect.signature(test).parameters), test)


def changed(*tasks: Task | str) -> Condition:
    """Runs the task only if the output of every one of ``tasks`` differs from
    the one in the last run of the flow that succeeded with the same
    parameters. Without such a run they count as changed.
    """
    return _about("changed", tasks)


def any_of(*tasks: Task | str) -> Condition:
    """Runs the task as soon as one of ``tasks`` succeeds, and skips it when
    none does. A parameter named like one that has not succeeded by then is
    ``None``. The others go on by themselves.
    """
    return _about("any_of", tasks)


def verified(*tasks: Task | str) -> Condition:
    """Runs the task after ``tasks``, and refuses the flow unless each of them
    has a verifier or an approval.
    """
    return _about("verified", tasks)


def _about(
    kind: Literal["changed", "any_of", "verified"], tasks: tuple[Task | str, ...]
) -> Condition:
    if not tasks:
        raise TypeError(f"vf.{kind} needs at least one task")
    names = [t if isinstance(t, str) else t.name for t in tasks]
    return Condition(kind, f"{kind}({', '.join(names)})", names)
