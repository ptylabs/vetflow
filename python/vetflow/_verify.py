"""Verifiers that look at a task's output before it counts, and the policies
that decide what a rejection does. The engine in Rust runs them and stores
every verdict.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

import pydantic


class Feedback(list[str]):
    """Why earlier outputs of the task were rejected, oldest first, as
    ``<verifier>: <feedback>``. A parameter annotated with this type receives
    it, and it is empty unless ``on_reject`` is ``vf.repair``.
    """

    __module__ = "vetflow"


class Verifier:
    """Looks at a task's output and says whether it counts. Made with
    ``vf.check`` or ``vf.schema``.
    """

    __module__ = "vetflow"

    def __init__(
        self,
        name: str,
        fn: Callable[[Any, pydantic.TypeAdapter[Any] | None], str | None],
        code: Callable[..., Any],
        *,
        schema: bool = False,
    ) -> None:
        self.name = name
        # Whether it checks the output against a type, as ``vf.schema`` does.
        self.schema = schema
        # Takes the output as plain JSON data and the adapter of the task's
        # return hint, if any, and returns the feedback of a rejection or None.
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

    def verdict(output: Any, hint: pydantic.TypeAdapter[Any] | None) -> str | None:
        passed = fn(hint.validate_python(output) if hint else output)
        if not isinstance(passed, bool):
            raise TypeError(
                f"check `{name}` returned {type(passed).__name__}, not True or False"
            )
        return None if passed else feedback

    return Verifier(name, verdict, fn)


def schema(hint: Any = None) -> Verifier:
    """A verifier that passes when the output matches ``hint``, a type such as
    a pydantic model, or the task's return hint when not given.

    Without it an output that breaks the return hint fails the task as an
    error. With it that output is a rejection, so ``vf.repair`` can send the
    mismatches back to the task. It has to come first in ``verify``, since the
    checks after it receive the output already typed.
    """
    own = None if hint is None else pydantic.TypeAdapter(hint)

    def verdict(
        output: Any, return_hint: pydantic.TypeAdapter[Any] | None
    ) -> str | None:
        adapter = own or return_hint
        if adapter is None:
            raise TypeError("vf.schema() needs a type or a task with a return hint")
        try:
            adapter.validate_python(output)
        except pydantic.ValidationError as err:
            return _mismatches(err)
        return None

    return Verifier("schema", verdict, verdict, schema=True)


def _mismatches(err: pydantic.ValidationError) -> str:
    """Every mismatch of a validation error, one per line."""
    lines = []
    for error in err.errors(include_url=False):
        where = ".".join(str(part) for part in error["loc"])
        lines.append(f"at {where}: {error['msg']}" if where else error["msg"])
    return "\n".join(lines)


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
