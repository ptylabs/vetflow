"""Verifiers that look at a task's output before it counts, and the policies
that decide what a rejection does. The engine in Rust runs them and stores
every verdict.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal


class Feedback(list[str]):
    """Why earlier outputs of the task were rejected, oldest first, as
    ``<verifier>: <feedback>``. A parameter annotated with this type receives
    it, and it is empty unless ``on_reject`` is ``vf.repair``.
    """

    __module__ = "vetflow"


class Verifier:
    """Looks at a task's output and says whether it counts. Made with
    ``vf.check``.
    """

    __module__ = "vetflow"

    def __init__(
        self, name: str, fn: Callable[[Any], str | None], code: Callable[..., Any]
    ) -> None:
        self.name = name
        # Takes the output and returns the feedback of a rejection, or None.
        self.fn = fn
        # The user's function, whose source goes into the task's cache key.
        self.code = code

    def __repr__(self) -> str:
        return f"<vetflow verifier {self.name}>"


def check(
    fn: Callable[[Any], bool], message: str | None = None, *, name: str | None = None
) -> Verifier:
    """A verifier that passes when ``fn(output)`` returns ``True``.

    ``fn`` receives the output as the task's return hint describes it, so a
    task that returns a pydantic model gives it the model. ``message`` is
    the feedback of a rejection. ``name`` is how its verdicts are stored, the
    function's name unless given, or ``check`` for a lambda.
    """
    if name is None:
        name = "check" if fn.__name__ == "<lambda>" else fn.__name__
    feedback = message or f"check `{name}` failed"

    def verdict(output: Any) -> str | None:
        passed = fn(output)
        if not isinstance(passed, bool):
            raise TypeError(
                f"check `{name}` returned {type(passed).__name__}, not True or False"
            )
        return None if passed else feedback

    return Verifier(name, verdict, fn)


@dataclass(frozen=True)
class OnReject:
    """What a rejection does. Made with ``vf.retry``, ``vf.repair`` or
    ``vf.abort``.
    """

    __module__ = "vetflow"

    policy: Literal["retry", "repair", "abort"]
    times: int = 0


def retry(times: int) -> OnReject:
    """Run the task again unchanged after a rejection, up to ``times`` more
    times."""
    return OnReject("retry", _times(times))


def repair(times: int) -> OnReject:
    """Run the task again after a rejection, up to ``times`` more times, with
    every earlier rejection in the parameter annotated with ``vf.Feedback``.
    """
    return OnReject("repair", _times(times))


def abort() -> OnReject:
    """Fail the whole run at the first rejection."""
    return OnReject("abort")


def _times(times: int) -> int:
    if not isinstance(times, int) or isinstance(times, bool) or times < 0:
        raise ValueError(f"times must be a whole number of at least 0, not {times!r}")
    return times
