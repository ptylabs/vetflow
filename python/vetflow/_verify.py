"""Verifiers that look at a task's output before it counts, and the policies
that decide what a rejection does. The engine in Rust runs them and stores
every verdict.
"""

from __future__ import annotations

import contextlib
import hashlib
import inspect
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal

import pydantic

from vetflow import _core
from vetflow._pool import Pool
from vetflow._schedule import seconds

# How long a verifier may take unless it says otherwise.
_TIMEOUT = timedelta(minutes=10)


class Feedback(list[str]):
    """Why earlier outputs of the task were rejected, oldest first, as
    ``<verifier>: <feedback>``. A parameter annotated with this type receives
    it, and it is empty unless ``on_reject`` is ``vf.repair``.
    """

    __module__ = "vetflow"


class _Check:
    """What one verifier call receives."""

    def __init__(
        self,
        output: Any,
        hint: pydantic.TypeAdapter[Any] | None,
        inputs: dict[str, Any],
        calls: _core.Calls,
    ) -> None:
        # The output as plain JSON data.
        self.output = output
        # The adapter of the task's return hint, if it has one.
        self.hint = hint
        # The outputs of the tasks it ran after, by task name.
        self.inputs = inputs
        # Stores its calls to a model as steps of the task, and takes their turns
        # in pools.
        self.calls = calls

    @contextlib.contextmanager
    def turn(self, pool: Pool | None) -> Iterator[None]:
        """Holds a slot of ``pool`` for the ``with`` block, if there is one."""
        if pool is None:
            yield
            return
        turn = self.calls.take_turn(pool)
        try:
            yield
        finally:
            turn.leave()


class Verifier:
    """Looks at a task's output and says whether it counts. Made with
    ``vf.check``, ``vf.schema``, ``vf.judge`` or ``vf.approve``.
    """

    __module__ = "vetflow"

    def __init__(
        self,
        name: str,
        fn: Callable[[_Check], str | None],
        key: str,
        *,
        schema: bool = False,
        own_type: bool = False,
        sees: Iterable[str] = (),
        approval: str | None = None,
        sends_to: str | None = None,
        timeout: float | timedelta = _TIMEOUT,
    ) -> None:
        self.name = name
        # Returns the feedback of a rejection, or None when the output passes.
        self.fn = fn
        # Goes into the task's cache key, so changing the verifier gives the
        # output a fresh run.
        self.key = key
        # Whether it checks the output against a type, as ``vf.schema`` does.
        self.schema = schema
        # Whether that type is not the one in the task's return hint.
        self.own_type = own_type
        # The tasks whose outputs it reads, which the task has to run after.
        self.sees = list(sees)
        # Who has to approve the output, for ``vf.approve``, which the engine
        # handles itself instead of calling ``fn``.
        self.approval = approval
        # Where it sends what it looks at, for policies on labelled data.
        self.sends_to = sends_to
        # In seconds, without the time that it waits for a pool.
        self.timeout = seconds("timeout", timeout)

    def __repr__(self) -> str:
        return f"<vetflow verifier {self.name}>"


def _code_hash(fn: Callable[..., Any]) -> str:
    """Hash of the function's source, so editing it invalidates the cache.

    Limit: the helpers it calls are not hashed. Pass ``version`` when one changes.
    """
    try:
        code = inspect.getsource(fn).encode()
    except (OSError, TypeError):
        # A builtin such as ``bool`` has no code to hash either.
        compiled = getattr(fn, "__code__", None)
        code = compiled.co_code if compiled else fn.__qualname__.encode()
    return hashlib.sha256(code).hexdigest()[:16]


def check(
    fn: Callable[[Any], bool],
    message: str | None = None,
    *,
    name: str | None = None,
    timeout: float | timedelta = _TIMEOUT,
) -> Verifier:
    """A verifier that passes when ``fn(output)`` returns ``True``.

    ``fn`` receives the output as the task's return hint describes it, so a
    task that returns a pydantic model gives it the model. ``message`` is
    the feedback of a rejection. ``name`` is how its verdicts are stored, the
    function's name unless given, or ``check`` for a lambda. When ``fn`` takes
    longer than ``timeout``, in seconds or a ``timedelta``, the attempt fails with
    an error.
    """
    if name is None:
        name = "check" if fn.__name__ == "<lambda>" else fn.__name__
    feedback = message or f"check `{name}` failed"

    def verdict(check: _Check) -> str | None:
        output = check.output
        if check.hint:
            output = check.hint.validate_python(output)
        passed = fn(output)
        if not isinstance(passed, bool):
            raise TypeError(
                f"check `{name}` returned {type(passed).__name__}, not True or False"
            )
        return None if passed else feedback

    return Verifier(name, verdict, _code_hash(fn), timeout=timeout)


def schema(hint: Any = None) -> Verifier:
    """A verifier that passes when the output matches ``hint``, a type such as
    a pydantic model, or the task's return hint when not given.

    Without it an output that breaks the return hint fails the task as an
    error. With it that output is a rejection, so ``vf.repair`` can send the
    mismatches back to the task. It has to come first in ``verify``, since the
    checks after it receive the output already typed.
    """
    own = None if hint is None else pydantic.TypeAdapter(hint)

    def verdict(check: _Check) -> str | None:
        adapter = own or check.hint
        if adapter is None:
            raise TypeError("vf.schema() needs a type or a task with a return hint")
        try:
            adapter.validate_python(check.output)
        except pydantic.ValidationError as err:
            return _mismatches(err)
        return None

    key = "" if hint is None else repr(hint)
    return Verifier("schema", verdict, key, schema=True, own_type=hint is not None)


def approve(by: str) -> Verifier:
    """A verifier that leaves each output to a person once the other
    verifiers pass. The task waits as ``waiting``, the run stops when nothing
    else can go on, and ``vetflow approve <run>/<task>`` or ``vetflow reject
    <run>/<task> --reason ...`` decides. ``by`` names who is expected to, such
    as a team. A rejection goes through ``on_reject`` like any other, so under
    ``vf.repair`` the task runs again with the person's reason.
    """
    if not isinstance(by, str) or not by:
        raise ValueError(f"by must name who approves, not {by!r}")
    return Verifier("approve", _person_decides, by, approval=by)


def _person_decides(check: _Check) -> str | None:  # pragma: no cover
    raise RuntimeError("a person decides with vetflow approve or vetflow reject")


def _mismatches(err: pydantic.ValidationError) -> str:
    """Every mismatch of a validation error, one per line."""
    lines = []
    for error in err.errors(include_url=False):
        where = ".".join(str(part) for part in error["loc"])
        lines.append(f"at {where}: {error['msg']}" if where else error["msg"])
    return "\n".join(lines)


@dataclass(frozen=True)
class OnReject:
    """What a rejection does. Made with ``vf.retry``, ``vf.repair``,
    ``vf.abort`` or ``vf.escalate``.
    """

    __module__ = "vetflow"

    policy: Literal["retry", "repair", "abort", "escalate"]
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


def escalate() -> OnReject:
    """Leave a rejected output to a person, who approves it with ``vetflow
    approve`` or rejects it with ``vetflow reject``, which fails the task.
    """
    return OnReject("escalate")


def _times(times: int) -> int:
    if not isinstance(times, int) or isinstance(times, bool) or times < 0:
        raise ValueError(f"times must be a whole number of at least 0, not {times!r}")
    return times
