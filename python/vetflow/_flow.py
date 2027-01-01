"""Tasks, flows and runs, on top of the Rust engine in ``vetflow._core``."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import copy
import hashlib
import inspect
import json
import keyword
import os
import signal
import sys
import threading
import tomllib
import traceback
import types
import typing
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterable,
    Iterator,
    Mapping,
)
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Literal, TypeVar, overload

import pydantic
from pydantic_core import to_jsonable_python

from vetflow import _core, _shape
from vetflow._budget import Budget
from vetflow._conditions import Condition
from vetflow._labels import Policy, names
from vetflow._pool import Pool
from vetflow._runner import Process, Runner, Wasm, environment
from vetflow._schedule import After, ScheduleSpec, moment, seconds
from vetflow._verify import Feedback, Note, OnReject, Verifier, _Check, _code_hash
from vetflow.secret import SecretRef

# Whether a verifier passes an output, and what it says about it.
_Said = tuple[bool, str | None]

RunIf = Literal["all_succeeded", "all_done", "any_failed"]

# The log of the attempt running in this thread or this asyncio task.
_current_log: contextvars.ContextVar[_core.TaskLog | None] = contextvars.ContextVar(
    "vetflow_log", default=None
)


# The step whose call is running in this thread or this asyncio task.
_current_step: contextvars.ContextVar[_core.OpenStep | None] = contextvars.ContextVar(
    "vetflow_step", default=None
)

T = TypeVar("T")
# What the call of a step depends on.
R = TypeVar("R")


def log(message: object) -> None:
    """Adds ``message`` to the running attempt's log, with the task's secrets
    replaced. Outside a task it prints to stderr.

    Limit: a thread the task starts itself writes to stderr unless it runs in a
    copy of the context, as ``contextvars.copy_context().run`` gives.
    """
    task_log = _current_log.get()
    if task_log is None:
        print(message, file=sys.stderr)
    else:
        task_log.write(str(message))


class Failures(dict[str, str]):
    """What did not succeed among the dependencies, with its state and reason.
    A parameter annotated with this type receives the instances that a mapped
    or spawned task tolerated, as ``fetch[3]``, and with a ``run_if`` other
    than the default the whole tasks too.
    """

    __module__ = "vetflow"


class Context:
    """The run a task is part of. A parameter annotated with this type receives
    it.
    """

    __module__ = "vetflow"

    def __init__(self, attempt: _core.Attempt) -> None:
        self._attempt = attempt

    @property
    def run_id(self) -> str:
        """The id of the run, as ``vetflow show`` takes it."""
        return self._attempt.run_id

    @property
    def task(self) -> str:
        """The name of the task in the run, such as ``resize[3]`` for an instance."""
        return self._attempt.task

    @property
    def attempt(self) -> int:
        """The number of this attempt, from 1."""
        return self._attempt.number

    def spawn(self, task: Task | str, input: Any) -> None:
        """Adds an instance of ``task`` to the run, which gets ``input``.

        ``task`` has to be in the flow and name this one in ``spawned_by``,
        except that a spawned task can always spawn more of itself. The
        instance starts once this task succeeds, after its verifiers and its
        approval if it has any. If this attempt fails or its output is
        rejected, the instance never runs.
        """
        name = task.name if isinstance(task, Task) else task
        self._attempt.spawn(name, _json_text(input, f"the input for {name}"))

    def end_schedule(self) -> None:
        """Ends the schedule that started this run, for a flow whose work is done.

        It takes effect once this attempt succeeds, and the run goes on as usual.
        ``vetflow schedules --restart`` begins it again. A run that no schedule
        started has nothing to end.
        """
        self._attempt.end_schedule()

    @property
    def cancelled(self) -> bool:
        """Whether nobody waits for this attempt any more, because someone
        cancelled the task or its time ran out.

        Python cannot stop a plain function halfway, so a long loop should look
        at this from time to time and return. What it returns is thrown away. An
        ``async def`` body does not need it, since it stops at its next ``await``.
        """
        return self._attempt.is_cancelled()

    @overload
    def output_of(self, run_id: str, task: Task | str) -> Any: ...

    @overload
    def output_of(self, run_id: str, task: Task | str, *, returns: type[T]) -> T: ...

    def output_of(self, run_id: str, task: Task | str, *, returns: Any = None) -> Any:
        """What ``task`` returned in another run, such as one of ``after_runs``.

        With ``returns`` the output is read into that type. It fails when the task
        did not succeed there, and when its output has a data label that this task
        neither declares nor reads.
        """
        name = task.name if isinstance(task, Task) else task
        return _answer(self._attempt.output_of(run_id, name), _adapter(returns))

    @overload
    def step(self, name: str, call: Callable[[], Any]) -> Any: ...

    @overload
    def step(self, name: str, call: Callable[[], Any], *, returns: type[T]) -> T: ...

    @overload
    def step(self, name: str, call: Callable[[R], Any], *, request: R) -> Any: ...

    @overload
    def step(
        self,
        name: str,
        call: Callable[[R], Any],
        *,
        request: R,
        returns: type[T],
    ) -> T: ...

    def step(
        self,
        name: str,
        call: Callable[..., Any],
        *,
        request: Any = None,
        returns: Any = None,
    ) -> Any:
        """Makes a call to the outside world once and returns its answer.

        The answer is stored before this returns, and a later attempt that
        reaches a step with the same ``name`` and ``request`` gets it without
        running ``call``. ``request`` is whatever the answer depends on, such
        as the prompt, and ``call`` receives it, so what is stored is what was
        sent. Without a request ``call`` takes no arguments. After a verifier or
        a person rejects the output, the next attempt makes every call again.

        The answer comes back as plain JSON data, or as a ``returns`` when one
        is given. A step that raises, or whose answer is not a ``returns``, is
        not kept.

        Limit: a crash after the call and before its answer is stored makes the
        call again, so it can happen twice.
        """
        hint = _adapter(returns)
        sent = _sent(name, call, request)
        text = _json_text(request, f"the request of {name}")
        step = self._attempt.begin(name, text, _type_name(returns))
        if isinstance(step, str):
            return _answer(step, hint)
        with _open_step(step):
            try:
                answer = _answer_text(name, call(*sent), hint)
            except Exception as err:
                step.fail(_reason(err))
                raise
        return _answer(step.succeed(answer), hint)

    @overload
    async def step_async(
        self, name: str, call: Callable[[], Awaitable[Any]]
    ) -> Any: ...

    @overload
    async def step_async(
        self, name: str, call: Callable[[], Awaitable[Any]], *, returns: type[T]
    ) -> T: ...

    @overload
    async def step_async(
        self, name: str, call: Callable[[R], Awaitable[Any]], *, request: R
    ) -> Any: ...

    @overload
    async def step_async(
        self,
        name: str,
        call: Callable[[R], Awaitable[Any]],
        *,
        request: R,
        returns: type[T],
    ) -> T: ...

    async def step_async(
        self,
        name: str,
        call: Callable[..., Awaitable[Any]],
        *,
        request: Any = None,
        returns: Any = None,
    ) -> Any:
        """``step`` for ``async def`` tasks, where ``call`` returns something to
        await."""
        hint = _adapter(returns)
        sent = _sent(name, call, request)
        text = _json_text(request, f"the request of {name}")
        try:
            step = self._attempt.begin(name, text, _type_name(returns))
        except ValueError:
            # A preview stopped it. Those that start together with it get to do so, and
            # their answers are stored before the task ends with this error.
            await asyncio.sleep(0)
            await asyncio.to_thread(self._attempt.let_calls_end)
            raise
        if isinstance(step, str):
            return _answer(step, hint)
        # Storing waits for the disk, which would hold up the other tasks of
        # the loop, so a thread does it.
        with _open_step(step):
            try:
                answer = _answer_text(name, await call(*sent), hint)
            except Exception as err:
                await asyncio.to_thread(step.fail, _reason(err))
                raise
        return _answer(await asyncio.to_thread(step.succeed, answer), hint)

    @contextlib.contextmanager
    def turn(self, pool: Pool) -> Iterator[None]:
        """Waits until ``pool`` has room for one more call, and keeps its slot for
        the ``with`` block. The wait does not count against the ``timeout`` of the
        task, though it does against a budget of time.

        Used inside the ``call`` of a step, an answer that is already stored takes
        no turn. Take one at a time, since a call that waits while it holds the last
        slot of the same pool waits for ever.
        """
        turn = self._attempt.take_turn(pool)
        try:
            yield
        finally:
            turn.leave()

    @contextlib.asynccontextmanager
    async def turn_async(self, pool: Pool) -> AsyncIterator[None]:
        """``turn`` for ``async def`` tasks, with ``async with``."""
        done: concurrent.futures.Future[_core.Turn] = concurrent.futures.Future()
        self._attempt.take_turn_later(pool, done)
        turn = await asyncio.wrap_future(done)
        try:
            yield
        finally:
            turn.leave()

    def record_usage(
        self, input_tokens: int, output_tokens: int, cost: float | None = None
    ) -> None:
        """Adds what a call to a language model used to the step it is in, which
        ``vetflow task`` and ``vetflow show`` report. Only works inside the
        ``call`` of a step.
        """
        step = _current_step.get()
        if step is None:
            raise RuntimeError("record_usage only works inside the call of a step")
        step.record_usage(input_tokens, output_tokens, cost)


@contextlib.contextmanager
def _open_step(step: _core.OpenStep) -> Iterator[None]:
    """Sends what ``record_usage`` is told to ``step``."""
    token = _current_step.set(step)
    try:
        yield
    finally:
        _current_step.reset(token)


def _sent(name: str, call: Callable[..., Any], request: Any) -> tuple[Any, ...]:
    """What the call of a step receives, its request if it has one."""
    if request is None:
        return ()
    with contextlib.suppress(ValueError):  # Some built-in functions do not say.
        try:
            inspect.signature(call).bind(request)
        except TypeError:
            raise TypeError(
                f"the call of step {name} receives its request, so it has to take one"
                " argument, as in `lambda request: ask(request)`"
            ) from None
    return (request,)


def _type_name(hint: Any) -> str | None:
    if hint is None:
        return None
    return hint.__name__ if isinstance(hint, type) else str(hint)


def _answer_text(name: str, answer: Any, hint: pydantic.TypeAdapter[Any] | None) -> str:
    """What the call of a step returned as JSON text, in the shape of ``hint``."""
    if hint is not None:
        answer = hint.dump_python(hint.validate_python(answer))
    return _json_text(answer, f"the answer of {name}")


def _answer(text: str, hint: pydantic.TypeAdapter[Any] | None) -> Any:
    return json.loads(text) if hint is None else hint.validate_json(text)


def _reason(err: Exception) -> str:
    return f"{type(err).__name__}: {err}"


def _checked_budget(owner: str, budget: Budget | None) -> Budget | None:
    if budget is not None and not isinstance(budget, Budget):
        raise TypeError(f"{owner}: budget takes vf.budget(...), not {budget!r}")
    return budget


@dataclass(frozen=True)
class _Map:
    """How a task maps over a list, as ``Task.map`` was called."""

    over: str
    item: str | None
    key: Callable[[Any], str] | None
    tolerate: int


def _seconds(task: str, option: str, time: float | timedelta | None) -> float | None:
    return None if time is None else seconds(f"{task}: {option}", time)


class Task:
    """A function registered as a task. Calling it still runs the function."""

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        cache: bool = False,
        retries: int = 0,
        retry_delay: float | timedelta | None = None,
        timeout: float | timedelta | None = None,
        pool: Pool | None = None,
        on: str | None = None,
        budget: Budget | None = None,
        version: str | None = None,
        depends_on: Dependency | Iterable[Dependency] = (),
        secrets: Mapping[str, SecretRef] | None = None,
        run_if: RunIf = "all_succeeded",
        verify: Iterable[Verifier] = (),
        on_reject: OnReject | None = None,
        spawned_by: Task | str | Iterable[Task | str] = (),
        item: str | None = None,
        tolerate: int = 0,
        labels: str | Iterable[str] = (),
        removes: str | Iterable[str] = (),
        sends_to: str | Iterable[str] | None = None,
        runner: Runner | None = None,
    ) -> None:
        self.fn = fn
        self.runner = runner
        self.is_async = inspect.iscoroutinefunction(fn)
        self.name = name or fn.__name__
        self.cache = cache
        self.retries = retries
        self.retry_delay = _seconds(self.name, "retry_delay", retry_delay)
        self.timeout = _seconds(self.name, "timeout", timeout)
        if pool is not None and not isinstance(pool, Pool):
            raise TypeError(f"{self.name}: pool takes vf.pool(...), not {pool!r}")
        self.pool = pool
        self.on = on
        self.budget = _checked_budget(self.name, budget)
        verify = list(verify)
        for verifier in verify:
            if not isinstance(verifier, Verifier):
                raise TypeError(
                    f"{self.name}: verify takes verifiers such as vf.check(...),"
                    f" not {verifier!r}"
                )
        # A person approves after the others pass, wherever vf.approve is listed.
        self.verifiers = [v for v in verify if v.approval is None]
        approvals = [v.approval for v in verify if v.approval is not None]
        if len(approvals) > 1:
            raise TypeError(f"{self.name}: verify takes one vf.approve at most")
        self.approval = approvals[0] if approvals else None
        if any(v.schema for v in self.verifiers[1:]):
            raise TypeError(f"{self.name}: vf.schema() has to come first in verify")
        if on_reject is not None and not isinstance(on_reject, OnReject):
            raise TypeError(
                f"{self.name}: on_reject takes vf.retry(n), vf.repair(n),"
                f" vf.abort() or vf.escalate(), not {on_reject!r}"
            )
        self.on_reject = on_reject or OnReject("retry", 0)
        if runner is not None and not isinstance(runner, Process | Wasm):
            raise TypeError(
                f"{self.name}: runner takes vf.process(...) or vf.wasm(...),"
                f" not {runner!r}"
            )
        self.version = version or _version(fn, self.verifiers, runner)
        if isinstance(depends_on, (Task, str, Condition)):
            depends_on = [depends_on]
        depends_on = list(depends_on)
        self.conditions = [d for d in depends_on if isinstance(d, Condition)]
        self.depends_on = [
            d.name if isinstance(d, Task) else d
            for d in depends_on
            if not isinstance(d, Condition)
        ]
        if run_if not in ("all_succeeded", "all_done", "any_failed"):
            raise ValueError(
                "run_if must be 'all_succeeded', 'all_done' or 'any_failed',"
                f" not {run_if!r}"
            )
        self.run_if = run_if
        # Whether each parameter needs a value, having no default.
        self.parameters = {
            name: parameter.default is inspect.Parameter.empty
            for name, parameter in inspect.signature(fn).parameters.items()
        }
        self.secrets = dict(secrets or {})
        for name in self.secrets:
            if name not in self.parameters:
                raise TypeError(
                    f"{self.name} declares the secret {name} but has no parameter"
                    " with that name"
                )
        self.mapping: _Map | None = None
        if isinstance(spawned_by, (Task, str)):
            spawned_by = [spawned_by]
        self.spawned_by = [t.name if isinstance(t, Task) else t for t in spawned_by]
        if not self.spawned_by and (item is not None or tolerate != 0):
            raise TypeError(f"{self.name}: item and tolerate need spawned_by")
        self._check_instances(item, tolerate)
        self.item = item
        self.tolerate = tolerate
        self.labels = names(labels)
        self.removes = names(removes)
        # None when the task does not say.
        self.sends_to = None if sends_to is None else names(sends_to)

    def _check_instances(self, item: str | None, tolerate: int) -> None:
        if not isinstance(tolerate, int) or tolerate < 0:
            raise ValueError(f"tolerate must be 0 or more, not {tolerate!r}")
        if item is not None and item not in self.parameters:
            raise TypeError(f"{self.name} has no parameter {item} for the element")

    def map(
        self,
        over: Task | str,
        *,
        item: str | None = None,
        key: Callable[[Any], str] | None = None,
        tolerate: int = 0,
    ) -> Task:
        """This task run once per element of the list that ``over`` returns.

        Each element is an instance with its own state, retries, timeout,
        verifiers and cache entry, named ``fetch[0]``, ``fetch[1]`` and so on.
        A later task with a parameter named like this one gets the list of
        their outputs, in order.

        ``item`` is the parameter that receives the element, and is only
        needed when the function has more than one that could be it. ``key``
        takes an element and returns the name of its instance, as in
        ``fetch[madrid]``. Names can be read without the master key of the
        store, so a key must not hold private data. ``tolerate`` is how many
        instances may fail without failing the task, and their outputs are
        left out of the list.
        """
        self._check_instances(item, tolerate)
        mapped = copy.copy(self)
        name = over.name if isinstance(over, Task) else over
        mapped.mapping = _Map(name, item, key, tolerate)
        return mapped

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.fn(*args, **kwargs)

    def __repr__(self) -> str:
        return f"<vetflow task {self.name}>"


# What a task can depend on.
Dependency = Task | str | Condition


@overload
def task(fn: Callable[..., Any], **options: Any) -> Task: ...


@overload
def task(
    fn: None = None,
    *,
    name: str | None = None,
    cache: bool = False,
    retries: int = 0,
    retry_delay: float | timedelta | None = None,
    timeout: float | timedelta | None = None,
    pool: Pool | None = None,
    on: str | None = None,
    budget: Budget | None = None,
    version: str | None = None,
    depends_on: Dependency | Iterable[Dependency] = (),
    secrets: Mapping[str, SecretRef] | None = None,
    run_if: RunIf = "all_succeeded",
    verify: Iterable[Verifier] = (),
    on_reject: OnReject | None = None,
    spawned_by: Task | str | Iterable[Task | str] = (),
    item: str | None = None,
    tolerate: int = 0,
    labels: str | Iterable[str] = (),
    removes: str | Iterable[str] = (),
    sends_to: str | Iterable[str] | None = None,
    runner: Runner | None = None,
) -> Callable[[Callable[..., Any]], Task]: ...


# The first form leaves its options unchecked, to not list them a third time.
def task(  # type: ignore[misc]
    fn: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    cache: bool = False,
    retries: int = 0,
    retry_delay: float | timedelta | None = None,
    timeout: float | timedelta | None = None,
    pool: Pool | None = None,
    on: str | None = None,
    budget: Budget | None = None,
    version: str | None = None,
    depends_on: Dependency | Iterable[Dependency] = (),
    secrets: Mapping[str, SecretRef] | None = None,
    run_if: RunIf = "all_succeeded",
    verify: Iterable[Verifier] = (),
    on_reject: OnReject | None = None,
    spawned_by: Task | str | Iterable[Task | str] = (),
    item: str | None = None,
    tolerate: int = 0,
    labels: str | Iterable[str] = (),
    removes: str | Iterable[str] = (),
    sends_to: str | Iterable[str] | None = None,
    runner: Runner | None = None,
) -> Task | Callable[[Callable[..., Any]], Task]:
    """Turns a function into a task, with ``@vf.task`` or ``@vf.task(...)``.

    ``cache`` reuses a stored output when the code, the inputs and the run
    parameters are the same. ``retries`` gives extra attempts after an
    error or a timeout. ``timeout`` and ``retry_delay`` are in seconds or a
    ``timedelta``. ``retry_delay`` is the wait before the first retry, 0.2
    seconds unless set, and it doubles after each failure. ``pool``, made with
    ``vf.pool``, makes each attempt wait for a slot that it shares with other runs.
    ``on``, such as ``"gpu"``, runs the function on another machine, one where
    ``vf.work`` takes tasks with that name.
    ``budget``, made with
    ``vf.budget``, limits what all the attempts of the task may use together, and
    using it up is not retried. ``version`` replaces the hash of the function's
    source in the cache key. ``depends_on`` adds tasks that must finish
    first without passing their output, and conditions such as ``vf.when``,
    ``vf.changed`` or ``vf.any_of`` that skip the task unless they hold.
    ``secrets`` maps parameter names to sources from ``vf.secret``.

    ``run_if`` says when the task runs, given how its dependencies ended.
    ``"all_succeeded"`` is the default. ``"all_done"`` runs it once they all
    ended, whatever the result, as for cleaning up, and ``"any_failed"``
    only when at least one did not succeed, as for an alert. Inputs from a
    dependency that did not succeed are ``None``, and a parameter annotated
    with ``vf.Failures`` receives which ones did not and why.

    ``verify`` lists verifiers, such as ``vf.check``, that look at each
    output in order before it counts. Once they all pass the task is
    ``verified``. ``vf.approve`` among them makes a person approve the
    output after the others pass. ``on_reject`` says what a rejection does,
    ``vf.retry(n)``, ``vf.repair(n)``, ``vf.abort()`` or ``vf.escalate()``,
    and without it the first rejection fails the task. Under ``vf.repair`` a
    parameter annotated with ``vf.Feedback`` receives why the earlier outputs
    were rejected.

    ``spawned_by`` names the tasks that may add instances of this one to the
    run with ``vf.Context.spawn``. A later task with a parameter named like
    this one gets the list of their outputs. ``item`` is the parameter that
    receives what the instance was spawned with, and is only needed when the
    function has more than one that could be it. ``tolerate`` is how many
    instances may fail without failing the task, and their outputs are left
    out of the list.

    ``labels`` says what kind of data the output has, such as ``"pii"``, and
    every task after this one handles data with that label. ``removes`` says
    which labels the output no longer has because the task takes that data
    out, which needs something in ``verify`` to vouch for it. ``sends_to``
    names where the function sends what it handles, such as ``"openai"``, or
    is empty for nowhere. A task that reads data with a label that has a
    ``vf.deny`` policy is refused without it.

    ``runner``, made with ``vf.process`` or ``vf.wasm``, gives the work to a program
    or to a WebAssembly component. The function is never called then. Its
    parameters say what the task reads and its return hint what the program has to
    give, so its body can be ``...``.
    """

    def wrap(fn: Callable[..., Any]) -> Task:
        return Task(
            fn,
            name=name,
            cache=cache,
            retries=retries,
            retry_delay=retry_delay,
            timeout=timeout,
            pool=pool,
            on=on,
            budget=budget,
            version=version,
            depends_on=depends_on,
            secrets=secrets,
            run_if=run_if,
            verify=verify,
            on_reject=on_reject,
            spawned_by=spawned_by,
            item=item,
            tolerate=tolerate,
            labels=labels,
            removes=removes,
            sends_to=sends_to,
            runner=runner,
        )

    if fn is not None:
        return wrap(fn)
    return wrap


@dataclass(frozen=True)
class Report:
    """How a run ended. ``outputs`` holds the JSON output of each finished task.
    The instances of a mapped or spawned task are in it too, as ``fetch[0]``.
    ``asked`` has the tasks that wait for a person, with who is expected to
    decide, or None when a verifier escalated the output to nobody by name."""

    run_id: str
    state: str
    tasks: dict[str, str]
    outputs: dict[str, Any]
    asked: dict[str, str | None] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.state == "succeeded"

    def raise_for_failure(self) -> None:
        """Raises ``RunFailed`` unless the run succeeded."""
        if not self.ok:
            raise RunFailed(self)

    def __repr__(self) -> str:
        states = list(self.tasks.values())
        counts = [
            f"{states.count(state)} {state}"
            for state in _TASK_STATES
            if state in states
        ]
        return f"Report({self.run_id} {self.state}, {', '.join(counts) or 'no tasks'})"


# Task states in the order a report counts them.
_TASK_STATES = [
    "done",
    "verified",
    "waiting",
    "failed",
    "skipped",
    "cancelled",
    "running",
    "pending",
]


class RunFailed(Exception):
    """Raised by ``Report.raise_for_failure``, with the report in ``report``."""

    __module__ = "vetflow"

    def __init__(self, report: Report) -> None:
        self.report = report
        failed = [name for name, state in report.tasks.items() if state == "failed"]
        waiting = [name for name, state in report.tasks.items() if state == "waiting"]
        message = f"run {report.run_id} {report.state}"
        if failed:
            message += f" at {_some(failed)}"
        if waiting:
            message += (
                f" for a person to decide on {_some(waiting)} with"
                " `vetflow approve` or `vetflow reject`"
            )
        if report.state == "paused":
            message += " until someone runs `vetflow resume`"
        message += f", see `vetflow show {report.run_id}`"
        super().__init__(message)


@dataclass(frozen=True)
class Late:
    """A flow that has not succeeded for too long, or a run that takes too long, for
    ``on_late``. ``message`` says it in a sentence.

    ``run_id`` is the run, or None when it is the flow. ``since`` is when the flow last
    succeeded, or when the run began, and ``limit`` what the flow allows. ``is_over`` is
    True when the flow has succeeded again or the run has ended, and ``ended`` is then
    the state of the run.
    """

    __module__ = "vetflow"

    project: str
    flow: str
    run_id: str | None
    since: datetime
    limit: timedelta
    is_over: bool
    ended: str | None
    message: str


# What a flow calls when a run of it ends, and when it is late.
Hook = Callable[[Report], Any]
LateHook = Callable[[Late], Any]


def _late(
    news: tuple[str, str, str | None, int, float, bool, str | None, str],
) -> Late:
    """What the engine says about something late, as the hook gets it."""
    project, flow, run_id, since, limit, is_over, ended, message = news
    began = datetime.fromtimestamp(since / 1000, tz=UTC)
    allowed = timedelta(seconds=limit)
    return Late(project, flow, run_id, began, allowed, is_over, ended, message)


def _hook_caller(
    hook: Callable[[Any], Any] | None, read: Callable[..., Any]
) -> Callable[..., Any] | None:
    """What the engine calls instead of ``hook``. It returns a future at once and
    calls the hook on a thread of its own, or in the loop of the async tasks, with
    what ``read`` makes of the values that the engine gives. A
    hook that fails prints its traceback, since nobody waits for its result.
    """
    if hook is None:
        return None
    if not callable(hook):
        raise TypeError(f"a hook is a function that takes the report, not {hook!r}")

    def call(*news: Any) -> concurrent.futures.Future[None]:  # pragma: no cover
        future: concurrent.futures.Future[None] = concurrent.futures.Future()

        def work() -> None:
            told = read(news)
            try:
                result = hook(told)
                if inspect.isawaitable(result):

                    async def wait() -> None:
                        await result

                    asyncio.run_coroutine_threadsafe(wait(), _event_loop()).result()
            except Exception:
                of = f"run {told.run_id}" if told.run_id else told.flow
                print(f"the hook of {of} failed", file=sys.stderr)
                traceback.print_exc()
            if future.set_running_or_notify_cancel():
                future.set_result(None)

        threading.Thread(target=work, name="vetflow-hook", daemon=True).start()
        return future

    return call


def _limit(option: str, time: float | timedelta | None) -> float | None:
    limit = None if time is None else seconds(option, time)
    if limit == 0:
        raise ValueError(f"{option} must be over 0")
    return limit


def _some(names: list[str]) -> str:
    """The names in one line, only the first ten when a mapped task has more."""
    more = len(names) - 10
    return ", ".join(names[:10]) + (f" and {more} more" if more > 0 else "")


# The run params that say which interval a run covers.
_INTERVAL = ("interval_start", "interval_end")


class Flow:
    """A named set of tasks, up to ``max_parallel`` running at once.

    ``max_instances`` limits how many instances the mapped and spawned tasks of
    one run can have together. A list that would pass it fails its task, and so
    does a task that spawns too many.

    ``budget``, made with ``vf.budget``, limits what all the tasks of one run may
    use together.

    ``project`` defaults to the name in the nearest ``pyproject.toml``, and two
    projects never share cached outputs.

    ``policies``, made with ``vf.deny``, say where data with some label may not
    go. The flow does not start if a task would send it there.

    ``on_success`` and ``on_failure`` are functions, plain or async, that get the
    ``Report`` when a run ends as succeeded or as failed, also under
    ``vf.serve``. ``vf.webhook`` makes one that posts to a service. The run has
    ended by then, so one that raises, or takes more than a minute, changes
    nothing. A run that was cancelled calls none, and neither does a replay.
    ``on_waiting`` is called like them when all that a run has left waits for a
    person, and ``report.asked`` says which tasks and for whom.

    ``succeeds_every`` says that the flow has to succeed at least once in this time,
    and ``takes_at_most`` that no run takes longer, without the time that it waits for
    a person or an event. Both are seconds or a ``timedelta``. When one does not hold,
    ``vf.serve`` calls ``on_late`` with a ``Late``, once, and again when that is over.
    Nothing stops a run that takes too long.
    """

    def __init__(
        self,
        name: str,
        tasks: Iterable[Task],
        *,
        max_parallel: int = 4,
        max_instances: int = 10_000,
        budget: Budget | None = None,
        project: str | None = None,
        policies: Iterable[Policy] = (),
        on_success: Hook | None = None,
        on_failure: Hook | None = None,
        on_waiting: Hook | None = None,
        succeeds_every: float | timedelta | None = None,
        takes_at_most: float | timedelta | None = None,
        on_late: LateHook | None = None,
    ) -> None:
        if not isinstance(max_parallel, int) or max_parallel < 1:
            raise ValueError(f"max_parallel must be at least 1, not {max_parallel!r}")
        if not isinstance(max_instances, int) or max_instances < 1:
            raise ValueError(f"max_instances must be at least 1, not {max_instances!r}")
        if project is None:
            project = _default_project(_caller_folder())
        self.project = project
        self.name = name
        self.tasks = list(tasks)
        self.max_parallel = max_parallel
        self.max_instances = max_instances
        self.budget = _checked_budget(name, budget)
        self.policies = list(policies)
        for policy in self.policies:
            if not isinstance(policy, Policy):
                raise TypeError(f"policies takes vf.deny(...), not {policy!r}")
        for t in self.tasks:
            if not isinstance(t, Task):
                raise TypeError(f"{t!r} is not a task, decorate it with @vf.task")
        names = {t.name for t in self.tasks}
        self._specs = [_Spec(t, names) for t in self.tasks]
        for spec, t in zip(self._specs, self.tasks, strict=True):
            if "store" in spec.run_params():
                raise TypeError(
                    f"{t.name}: a run parameter cannot be called `store`, which is"
                    " where vf.run keeps the run"
                )
        self._schedules: list[ScheduleSpec] = []
        self._on_success = _hook_caller(on_success, _report)
        self._on_failure = _hook_caller(on_failure, _report)
        self._on_waiting = _hook_caller(on_waiting, _report)
        self.succeeds_every = _limit("succeeds_every", succeeds_every)
        self.takes_at_most = _limit("takes_at_most", takes_at_most)
        if on_late is not None and self.succeeds_every is self.takes_at_most is None:
            raise ValueError(
                "on_late is never called without succeeds_every or takes_at_most"
            )
        self._on_late = _hook_caller(on_late, _late)

    def schedule(
        self,
        cron: str | None = None,
        *,
        at: datetime | str | None = None,
        every: float | timedelta | None = None,
        since: Literal["start", "end"] = "start",
        after: After | None = None,
        event: str | None = None,
        files: str | os.PathLike[str] | None = None,
        settle: float | timedelta = 2,
        tz: str = "UTC",
        params: dict[str, Any] | None = None,
        on_overlap: Literal["skip", "wait", "allow"] | None = None,
        interval: bool = False,
        until: date | str | None = None,
        max_runs: int | None = None,
        until_succeeded: int | None = None,
    ) -> Flow:
        """Starts runs while ``vf.serve`` runs the flow, when one of these says.

        ``cron`` is an expression of five fields, or six when the first one is
        seconds. ``at`` is a single time, such as ``"2026-12-24T09:00"``.
        ``every`` starts a run now and then again so many seconds, or a
        ``timedelta``, after the last one started, or after the last run of the
        flow ended with ``since="end"``. ``after``, made with ``vf.after``, starts
        one when runs of another flow end. The run can read their ids in the param
        ``after_runs``, a list, and what they returned with
        ``vf.Context.output_of``. ``event`` starts one each time that
        ``vf.send_event`` or ``vetflow event`` sends an event of that name to the
        project of the flow, with its data in the param ``event``.

        ``files`` starts one when a file that matches a path such as
        ``"inbox/*.csv"`` appears or changes, and gives it the absolute paths in the
        param ``files``, a list. Those that change together go in one run, once
        they have stayed the same for ``settle`` seconds. ``**`` matches any
        folders, and a path begins in the folder of the process.

        ``tz`` is the time zone of all the times, and ``params`` are the run
        parameters.

        ``on_overlap`` says what happens when the schedule comes due while
        the flow still has an unfinished run. ``"skip"`` lets that occurrence
        go, ``"wait"`` starts one run as soon as the flow is free, and
        ``"allow"`` starts a run anyway. A ``cron`` and an ``every`` from the start
        skip unless told otherwise, and the others wait.

        With ``interval`` each run of a ``cron`` also gets the params
        ``interval_start`` and ``interval_end``, the time the schedule came due
        before and this time, in the form that ``vf.backfill`` gives them.

        A schedule goes on for ever unless something ends it, whichever comes
        first. ``until`` is its last day, or a time with a ``datetime``.
        ``max_runs`` ends it once it has started that many runs, and
        ``until_succeeded`` once that many of them succeeded. A task can end it too
        with ``vf.Context.end_schedule``.

        Returns the flow, so calls can be chained.
        """
        if (
            sum(when is not None for when in (cron, at, every, after, event, files))
            != 1
        ):
            raise TypeError(
                "schedule takes one of cron, at, every, after, event and files"
            )
        if since not in ("start", "end"):
            raise ValueError(f"since must be 'start' or 'end', not {since!r}")
        if since == "end" and every is None:
            raise TypeError("since only goes with every")
        if after is not None and not isinstance(after, After):
            raise TypeError(f"after takes vf.after(...), not {after!r}")
        if on_overlap not in (None, "skip", "wait", "allow"):
            raise ValueError(
                f"on_overlap must be 'skip', 'wait' or 'allow', not {on_overlap!r}"
            )
        params = params or {}
        if interval:
            self._check_interval_params(params)
        elif after is not None:
            self._check_params_with("after_runs", params)
        elif event is not None:
            self._check_params_with("event", params)
        elif files is not None:
            self._check_params_with("files", params)
        else:
            self._check_params(params)
        text = _json_text(params, "run parameters")
        for option, limit in (
            ("max_runs", max_runs),
            ("until_succeeded", until_succeeded),
        ):
            if limit is not None and limit < 1:
                raise ValueError(f"{option} must be at least 1, not {limit}")
        self._schedules.append(
            ScheduleSpec(
                cron=cron,
                at=moment(at),
                every=None if every is None else seconds("every", every),
                since=since,
                after=after,
                event=event,
                files=None if files is None else os.fspath(files),
                settle=seconds("settle", settle),
                tz=tz,
                params=text,
                overlap=on_overlap,
                interval=interval,
                until=until.isoformat() if isinstance(until, date) else until,
                max_runs=max_runs,
                until_succeeded=until_succeeded,
            )
        )
        return self

    def as_task(
        self,
        output: Task | str,
        *,
        name: str | None = None,
        params: Mapping[str, Any] | None = None,
        depends_on: Dependency | Iterable[Dependency] = (),
    ) -> Task:
        """This flow as a task of another one, whose output is the one of its
        task ``output``.

        A run parameter of this flow named like a task of the other one gets
        that task's output, and any other is a run parameter of the other flow
        too. ``params`` gives them something else by name, the output of a task
        when the value is a task and the value itself otherwise.

        Its tasks join the run as ``report/clean``, where ``report`` is
        ``name`` or the name of this flow. They start once a task in its place
        could, and it ends when they all have. ``depends_on`` works as in
        ``vf.task``. Schedules of this flow are not used.
        """
        return _FlowTask(self, output, name or self.name, params or {}, depends_on)

    def to_mermaid(self) -> str:
        """The flow as a Mermaid graph, a node per task and an arrow per dependency."""
        return _core.to_mermaid(self)

    def _check_interval_params(self, params: dict[str, Any]) -> None:
        """Like ``_check_params`` for a run that also gets the two ends of its
        interval, of which the tasks have to read at least one.
        """
        if given := [p for p in _INTERVAL if p in params]:
            raise TypeError(f"{given[0]} is given by vetflow, leave it out")
        read = {p for spec in self._specs for p in spec.run_params()}
        ends = [p for p in _INTERVAL if p in read]
        if not ends:
            raise TypeError(
                f"flow {self.name} has no task that reads {' or '.join(_INTERVAL)},"
                " so every run would do the same"
            )
        self._check_params(params | dict.fromkeys(ends))

    def _check_params_with(self, given: str, params: dict[str, Any]) -> None:
        """Like ``_check_params`` for a run that also gets the param ``given``, about
        what started it, which no task has to read.
        """
        if given in params:
            raise TypeError(f"{given} is given by vetflow, leave it out")
        read = any(given in spec.run_params() for spec in self._specs)
        self._check_params(params | {given: None} if read else params)

    def _check_params(self, params: dict[str, Any]) -> None:
        """Raises ``TypeError`` unless ``params`` gives every run parameter a
        task needs and nothing that no task would read.
        """
        tasks = [spec.name for spec in self._specs]
        named_like_tasks = [p for p in params if p in tasks]
        if named_like_tasks:
            raise TypeError(
                f"flow {self.name} has tasks named"
                f" {', '.join(named_like_tasks)}, so a parameter with that name"
                " gets the task's output and never the run parameter"
            )
        read: list[str] = []
        missing: list[str] = []
        for spec in self._specs:
            for p, is_needed in spec.run_params().items():
                read.append(p)
                if is_needed and p not in params and p not in missing:
                    missing.append(p)
        unread = [p for p in params if p not in read]
        if unread:
            raise TypeError(
                f"flow {self.name} has no task that reads the run parameters"
                f" {', '.join(unread)}"
            )
        if missing:
            raise TypeError(
                f"flow {self.name} needs the run parameters {', '.join(missing)}."
                " A parameter gets a task's output only when it has the task's"
                f" name, and the tasks are {', '.join(tasks)}"
            )


class _FlowTask(Task):
    """A flow used as a task, made with ``Flow.as_task``. Its parameters are
    the tasks and the run parameters of the outer flow that it reads."""

    def __init__(
        self,
        flow: Flow,
        output: Task | str,
        name: str,
        params: Mapping[str, Any],
        depends_on: Dependency | Iterable[Dependency],
    ) -> None:
        def body() -> Any:
            raise TypeError(f"{name} is a flow, run it with vf.run")

        super().__init__(body, name=name, version="flow", depends_on=depends_on)
        self.flow = flow
        self.result = output.name if isinstance(output, Task) else output
        names = [spec.name for spec in flow._specs]
        if self.result not in names:
            raise TypeError(
                f"flow {flow.name} has no task {self.result} to give its output,"
                f" the tasks are {', '.join(names)}"
            )
        # Whether each run parameter of the flow has to be given.
        needed: dict[str, bool] = {}
        for spec in flow._specs:
            for p, is_needed in spec.run_params().items():
                needed[p] = needed.get(p, False) or is_needed
        unread = [p for p in params if p not in needed]
        if unread:
            raise TypeError(
                f"flow {flow.name} has no task that reads the run parameters"
                f" {', '.join(unread)}"
            )
        self.constants = {
            p: value for p, value in params.items() if not isinstance(value, Task)
        }
        self.tasks_read = [t.name for t in params.values() if isinstance(t, Task)]
        # The name each of the others has in the outer flow.
        self.sources: dict[str, str] = {}
        for p, is_needed in needed.items():
            if p in self.constants:
                continue
            source = params[p].name if p in params else p
            self.sources[p] = source
            self.parameters[source] = self.parameters.get(source, False) or is_needed

    def map(self, *args: Any, **kwargs: Any) -> Task:
        raise TypeError(f"{self.name} is a flow, which cannot be mapped")


@dataclass(frozen=True)
class _WaitSpec:
    """The event that a task waits for."""

    event: str
    key: str | None
    timeout: float | None


class _WaitTask(Task):
    """A task that waits for an event, made with ``wait_for``. Its only parameter, if
    any, is what gives the key of the event."""

    def __init__(self, name: str, wait: _WaitSpec, **options: Any) -> None:
        def body() -> Any:
            raise TypeError(f"{name} waits for an event, so it cannot be called")

        super().__init__(body, name=name, version="event", **options)
        self.wait = wait
        if wait.key is not None:
            self.parameters[wait.key] = True

    def map(self, *args: Any, **kwargs: Any) -> Task:
        raise TypeError(f"{self.name} waits for an event, which cannot be mapped")


def wait_for(
    event: str,
    *,
    key: Task | str | None = None,
    timeout: float | timedelta | None = None,
    name: str | None = None,
    depends_on: Dependency | Iterable[Dependency] = (),
    verify: Iterable[Verifier] = (),
    on_reject: OnReject | None = None,
    labels: str | Iterable[str] = (),
) -> Task:
    """A task that waits for an event that ``vf.send_event`` or ``vetflow event``
    sends to the project of the flow, and whose output is the data of the event.

    The run is ``waiting`` while nothing else can go on, and no process has to be
    running then. ``vf.serve`` goes on with it once the event is there.

    With ``key``, a task or the name of a run parameter, it only takes an event sent
    with that value as its ``key``, such as the one about the same order. Without it
    any event of that name will do. Events count since the run was created, or since
    the event that started it, so one that comes early is not lost.

    ``timeout``, in seconds or a ``timedelta``, fails the task when no event comes in
    that time. The task is called like the event unless ``name`` says otherwise.
    With ``on_reject=vf.retry(n)`` an event that a verifier rejects is left aside, and
    the task waits for the next one.
    """
    wait = _WaitSpec(
        event=event,
        key=key.name if isinstance(key, Task) else key,
        timeout=None if timeout is None else seconds("timeout", timeout),
    )
    return _WaitTask(
        name or event,
        wait,
        depends_on=depends_on,
        verify=verify,
        on_reject=on_reject,
        labels=labels,
    )


@dataclass(frozen=True)
class _AskSpec:
    """How often a task asks and for how long, in seconds."""

    every: float
    timeout: float | None


class _AskTask(Task):
    """A task that asks until something is ready, made with ``wait_until``."""

    def __init__(self, fn: Callable[..., Any], asks: _AskSpec, **options: Any) -> None:
        super().__init__(fn, **options)
        self.asks = asks


@overload
def wait_until(
    fn: Callable[..., Any], *, every: float | timedelta, **options: Any
) -> Task: ...


@overload
def wait_until(
    fn: None = None,
    *,
    every: float | timedelta,
    timeout: float | timedelta | None = None,
    name: str | None = None,
    retries: int = 0,
    retry_delay: float | timedelta | None = None,
    pool: Pool | None = None,
    depends_on: Dependency | Iterable[Dependency] = (),
    secrets: Mapping[str, SecretRef] | None = None,
    run_if: RunIf = "all_succeeded",
    verify: Iterable[Verifier] = (),
    on_reject: OnReject | None = None,
    labels: str | Iterable[str] = (),
    removes: str | Iterable[str] = (),
    sends_to: str | Iterable[str] | None = None,
) -> Callable[[Callable[..., Any]], Task]: ...


# The first form leaves its options unchecked, as in ``task``.
def wait_until(  # type: ignore[misc]
    fn: Callable[..., Any] | None = None,
    *,
    every: float | timedelta,
    timeout: float | timedelta | None = None,
    name: str | None = None,
    retries: int = 0,
    retry_delay: float | timedelta | None = None,
    pool: Pool | None = None,
    depends_on: Dependency | Iterable[Dependency] = (),
    secrets: Mapping[str, SecretRef] | None = None,
    run_if: RunIf = "all_succeeded",
    verify: Iterable[Verifier] = (),
    on_reject: OnReject | None = None,
    labels: str | Iterable[str] = (),
    removes: str | Iterable[str] = (),
    sends_to: str | Iterable[str] | None = None,
) -> Task | Callable[[Callable[..., Any]], Task]:
    """Turns a function into a task that calls it from time to time until it finds
    something, such as a file, a row or a job that ended. What it finds is the output.

    A result that is false in an ``if``, such as ``None``, ``False`` or an empty list,
    means that it is not ready yet, and the function is called again ``every`` so many
    seconds, or a ``timedelta``. In between the task is ``waiting`` and takes none of
    the places of the flow. While nothing else can go on, ``vf.serve`` leaves the run
    and goes on with it when it is time to ask, and ``vf.run`` stays until the end.

    ``timeout`` fails the task when it is not ready in that time since the first call,
    also when no process was running meanwhile. An exception is an error of the task,
    with its ``retries``, and so is a call that takes more than ten minutes.

    The parameters of the function and the other options work as in ``vf.task``. The
    function cannot make steps or spawn tasks, and a replay takes what the old run
    found without calling it.
    """
    asks = _AskSpec(
        every=seconds("every", every),
        timeout=None if timeout is None else seconds("timeout", timeout),
    )

    def wrap(fn: Callable[..., Any]) -> Task:
        return _AskTask(
            fn,
            asks,
            name=name,
            retries=retries,
            retry_delay=retry_delay,
            pool=pool,
            depends_on=depends_on,
            secrets=secrets,
            run_if=run_if,
            verify=verify,
            on_reject=on_reject,
            labels=labels,
            removes=removes,
            sends_to=sends_to,
        )

    return wrap if fn is None else wrap(fn)


@dataclass(frozen=True)
class _Shell:
    """A command of ``shell``, as the Rust side reads it."""

    command: str
    reads: list[str]
    env: dict[str, str]
    folder: str | None


class _ShellTask(Task):
    """A task that runs a command, made with ``shell``. Its parameters are what the
    command reads."""

    def __init__(
        self, name: str, shell: _Shell, *, version: str | None, **options: Any
    ) -> None:
        def body(**_: Any) -> str:
            raise TypeError(f"{name} is a shell command, so it cannot be called")

        kind = inspect.Parameter.KEYWORD_ONLY
        parameters = [inspect.Parameter(read, kind) for read in shell.reads]
        body.__signature__ = inspect.Signature(parameters)  # type: ignore[attr-defined]
        super().__init__(body, name=name, version=version, **options)
        self.shell = shell
        if version is None:
            # The same command can print something else on another system.
            parts = [
                sys.platform,
                vars(shell),
                *([v.name, v.key] for v in self.verifiers),
            ]
            text = json.dumps(parts, sort_keys=True)
            self.version = hashlib.sha256(text.encode()).hexdigest()[:16]


def shell(
    name: str,
    command: str,
    *,
    reads: Task | str | Iterable[Task | str] = (),
    env: Mapping[str, str] | None = None,
    folder: str | os.PathLike[str] | None = None,
    cache: bool = False,
    retries: int = 0,
    retry_delay: float | timedelta | None = None,
    timeout: float | timedelta | None = None,
    pool: Pool | None = None,
    on: str | None = None,
    budget: Budget | None = None,
    version: str | None = None,
    depends_on: Dependency | Iterable[Dependency] = (),
    run_if: RunIf = "all_succeeded",
    verify: Iterable[Verifier] = (),
    on_reject: OnReject | None = None,
    spawned_by: Task | str | Iterable[Task | str] = (),
    item: str | None = None,
    tolerate: int = 0,
    labels: str | Iterable[str] = (),
    removes: str | Iterable[str] = (),
    sends_to: str | Iterable[str] | None = None,
) -> Task:
    """A task that runs a command of the shell, as you would write it in a terminal.

    What the command prints, without the line breaks at the end, is the output of the
    task, as text. That and what it writes to stderr go to the log. An exit status
    other than 0 fails the attempt, and so does the first line that fails in a command
    of several lines. It runs with the shell of the system, which is ``sh``, or ``cmd``
    on Windows. The log begins with the system, the folder and the command.

    ``reads`` names the tasks and the run parameters that the command needs. Each one
    is an environment variable with that name, so write ``"$day"`` in the command and
    never build it with an f-string, which would run whatever the value says. Text goes
    as it is, ``None`` leaves the variable unset and anything else goes as JSON.

    The command has the environment and the folder of this process. ``env`` adds
    variables and ``folder`` is another place to run it. Secrets cannot go here, use
    ``vf.process`` for a program that needs one. The other options are those of
    ``vf.task``.
    """
    if not isinstance(command, str):
        raise TypeError(f"{name}: the command is one text, not {command!r}")
    if isinstance(reads, Task | str):
        reads = [reads]
    names_read = [read.name if isinstance(read, Task) else read for read in reads]
    for read in names_read:
        if not (read.isascii() and read.isidentifier()) or keyword.iskeyword(read):
            raise ValueError(
                f"{name}: {read!r} cannot be the name of a variable, so the command"
                " cannot read it"
            )
    place = None if folder is None else os.fspath(folder)
    return _ShellTask(
        name,
        _Shell(command, names_read, environment(env), place),
        cache=cache,
        retries=retries,
        retry_delay=retry_delay,
        timeout=timeout,
        pool=pool,
        on=on,
        budget=budget,
        version=version,
        depends_on=depends_on,
        run_if=run_if,
        verify=verify,
        on_reject=on_reject,
        spawned_by=spawned_by,
        item=item,
        tolerate=tolerate,
        labels=labels,
        removes=removes,
        sends_to=sends_to,
    )


def run(
    flow: Flow, /, *, store: str | os.PathLike[str] | None = None, **params: Any
) -> Report:
    """Runs the flow until it ends and returns how it went.

    A run whose tasks wait for a person stops as ``waiting`` instead of
    holding the process, and a paused one stops as ``paused`` once its running
    tasks finish. ``vf.resume`` continues it once they decided, or once
    someone ran ``vetflow resume``.
    Keyword arguments other than ``store`` are the run parameters and must be
    convertible to JSON. Without ``store`` the run goes to the default store.
    """
    flow._check_params(params)
    return _run(flow, store, _json_text(params, "run parameters"), None)


def resume(
    flow: Flow, run_id: str, *, store: str | os.PathLike[str] | None = None
) -> Report:
    """Continues a run that stopped halfway, with the parameters it started with."""
    return _run(flow, store, "{}", run_id)


def replay(
    flow: Flow,
    run_id: str,
    *,
    start: Task | str | None = None,
    live: bool = False,
    store: str | os.PathLike[str] | None = None,
) -> Report:
    """Runs a finished run again as a new one, with the parameters it had and
    the answers that its steps and judges recorded, and returns how it went.

    The code of the tasks runs, but no step makes its call. The first one that
    the old run has no answer for, because the code or a prompt changed, fails
    the new run and the reason of its task names it. No secret is read either,
    and a task gets ``[redacted]`` in place of each. With ``live`` the calls
    without an answer are made and the secrets are read.

    With ``start`` only that task and those that depend on it run, and the
    others keep how they ended in the old run.

    Limit: what a task does outside its steps happens again, and a task that
    waited for a person waits again.
    """
    name = start.name if isinstance(start, Task) else start
    return _report(_core.replay(flow, run_id, name, live, store))


@dataclass(frozen=True)
class Interval:
    """One interval of ``vf.backfill`` and the run that covers it."""

    start: str
    end: str
    run_id: str
    state: str

    @property
    def ok(self) -> bool:
        return self.state == "succeeded"


def backfill(
    flow: Flow,
    start: date | str,
    end: date | str,
    /,
    *,
    every: str = "1d",
    tz: str = "UTC",
    parallel: int = 1,
    force: bool = False,
    store: str | os.PathLike[str] | None = None,
    **params: Any,
) -> list[Interval]:
    """Runs the flow once for each interval from the day ``start`` to the day
    ``end``, which is included, and returns every interval with its run.

    Each run gets the parameters ``interval_start`` and ``interval_end``, such as
    ``2026-11-01T00:00:00+01:00``, besides the other keyword arguments. ``every``
    is the length of an interval, such as ``1d``, ``6h``, ``1w`` or ``1mo``.

    Intervals that already have a succeeded run with the same parameters are left
    alone unless ``force`` is set, and unfinished runs are continued, so calling
    it again after a stop goes on where it was. A run that fails does not stop
    the others.
    """
    if parallel < 1:
        raise ValueError(f"parallel must be at least 1, not {parallel}")
    flow._check_interval_params(params)
    text = _json_text(params, "run parameters")
    spec = _BackfillSpec(str(start), str(end), every, tz, text, parallel, force)
    return [Interval(*row) for row in _core.backfill(flow, spec, store)]


def _run(flow: Flow, store: Any, params: str, run_id: str | None) -> Report:
    return _report(_core.run(flow, params, store, run_id))


def _report(
    ended: tuple[str, str, list[tuple[str, str]], str, dict[str, str | None]],
) -> Report:
    run_id, state, tasks, outputs, asked = ended
    return Report(run_id, state, dict(tasks), json.loads(outputs), asked)


def send_event(
    name: str,
    data: Any = None,
    *,
    key: str | int | None = None,
    project: str | None = None,
    store: str | os.PathLike[str] | None = None,
) -> None:
    """Tells the flows of a project that something happened.

    Those with ``flow.schedule(event=name)`` start a run each, with ``data``, which
    has to fit in JSON, in the param ``event``, and the runs that wait for it with
    ``vf.wait_for`` go on. ``key`` is what it is about, such as the number of an
    order, for those that only wait for one about the same. The event stays in the
    store for the flows that no process is serving. ``project`` is the one of this
    file unless given, like that of a flow.
    """
    project = project or _default_project(_caller_folder())
    text = _json_text(data, "the data of an event")
    actor = os.environ.get("USER") or os.environ.get("USERNAME") or "python"
    _core.send_event(
        project, name, None if key is None else str(key), text, actor, store
    )


def serve(
    flows: Iterable[Flow],
    *,
    store: str | os.PathLike[str] | None = None,
    max_runs: int | None = None,
    metrics: int | str | None = None,
    workers: int | str | None = None,
) -> None:
    """Keeps the flows going until Ctrl-C or SIGTERM.

    It starts runs as schedules come due and continues unfinished runs nobody
    executes. On a stop, running tasks get up to 10 seconds. ``max_runs``
    limits how many runs execute at once, unlimited by default.

    ``metrics`` is a port of this machine where Prometheus can read how the flows
    do, at ``/metrics``, or an address such as ``"0.0.0.0:9464"`` for others to
    reach it. They have the names of flows and tasks and no content.

    ``workers`` is an address such as ``"0.0.0.0:8402"``, or a port of this
    machine, where the machines that ``vetflow remote allow`` let in with the role
    ``worker`` connect with ``vf.work`` to run the tasks that have ``on``.
    """
    if max_runs is not None and max_runs < 1:
        raise ValueError(f"max_runs must be at least 1, not {max_runs}")
    flows = list(flows)
    with _until_stopped():
        _core.serve(flows, store, max_runs, _address(metrics), _address(workers))


def _address(place: int | str | None) -> str | None:
    """A port alone is one that only this machine reaches."""
    return f"127.0.0.1:{place}" if isinstance(place, int) else place


def work(
    flows: Iterable[Flow],
    *,
    host: str,
    port: int | None = None,
    takes: str | Iterable[str],
    slots: int = 1,
) -> None:
    """Runs tasks for a ``vf.serve`` on another machine, until Ctrl-C or SIGTERM.

    It takes the tasks of ``flows`` whose ``on`` is in ``takes``, up to ``slots`` at
    a time. ``host`` is the name that ``vetflow remote add`` gave to the other
    machine, and ``port`` is where it waits for workers, unless that is the port it
    was added with.

    Both sides need the same flows, since the code of the tasks does not travel. A
    task whose code is different here is left for another worker. The inputs, the
    output, the log and the steps do travel, encrypted, and the secrets of a task are
    read here. On a stop, the tasks it has get up to 10 seconds and then start again
    on another worker.
    """
    if slots < 1:
        raise ValueError(f"slots must be at least 1, not {slots}")
    with _until_stopped():
        _core.work(list(flows), host, port, names(takes), slots)


@contextlib.contextmanager
def _until_stopped() -> Iterator[None]:
    """Ends the block on Ctrl-C or SIGTERM."""
    previous = _raise_on_sigterm()
    try:
        yield
    except (KeyboardInterrupt, _Terminated):
        pass
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)


class _Terminated(Exception):
    """Raised by the SIGTERM handler that ``serve`` and ``work`` install."""


def _raise_on_sigterm() -> Any:
    """Makes SIGTERM stop them like Ctrl-C and returns the old handler, or
    ``None`` off the main thread, where handlers cannot be set.
    """

    def stop(signum: int, frame: Any) -> None:
        raise _Terminated

    try:
        return signal.signal(signal.SIGTERM, stop)
    except ValueError:
        return None


def _caller_folder() -> Path:
    """Folder of the file that created the flow, or the current one in a session."""
    caller = sys._getframe(2).f_globals.get("__file__")
    return Path(caller).resolve().parent if caller else Path.cwd()


def _default_project(start: Path) -> str:
    """The ``[project] name`` of the nearest ``pyproject.toml`` in ``start`` or
    above it, the folder holding that file when it has no name, or the name
    of ``start`` itself when there is no such file."""
    for folder in [start, *start.parents]:
        pyproject = folder / "pyproject.toml"
        if pyproject.is_file():
            with pyproject.open("rb") as f:
                name = tomllib.load(f).get("project", {}).get("name")
            return name or folder.name
    return start.name or "default"


@dataclass(frozen=True)
class _BackfillSpec:
    """What the Rust side reads from ``vf.backfill``, with parameters in JSON."""

    start: str
    end: str
    every: str
    tz: str
    params: str
    parallel: int
    force: bool


@dataclass(frozen=True)
class _MapSpec:
    """What the Rust side reads from ``Task.map``."""

    over: str
    item: str
    tolerate: int
    keyed: bool


@dataclass(frozen=True)
class _SpawnedSpec:
    """What the Rust side reads from ``spawned_by``."""

    by: list[str]
    item: str
    tolerate: int


@dataclass(frozen=True)
class _InnerSpec:
    """What the Rust side reads from a flow used as a task."""

    flow: Flow
    result: str
    sources: list[tuple[str, str]]
    constants: str


class _Spec:
    """What the Rust side reads from a task."""

    def __init__(self, task: Task, flow_tasks: set[str]) -> None:
        self.task = task
        self.name = task.name
        self.retries = task.retries
        self.retry_delay = task.retry_delay
        self.timeout = task.timeout
        self.pool = task.pool
        self.on = task.on
        self.budget = task.budget
        self.cache = task.cache
        self.version = task.version
        self.run_if = task.run_if
        self.is_async = task.is_async
        self.secrets = list(task.secrets.items())
        self.verifiers = [(v.name, v.timeout) for v in task.verifiers]
        self.on_reject = (task.on_reject.policy, task.on_reject.times)
        self.approval = task.approval
        self.labels = task.labels
        self.removes = task.removes
        self.sends_to = task.sends_to
        self.verifiers_send_to = [
            v.sends_to for v in task.verifiers if v.sends_to is not None
        ]
        # The parameters, if any, that receive the failed dependencies, the
        # feedback of earlier rejections and the run.
        kinds = typing.get_type_hints(task.fn)
        self.failures_param = next(
            (p for p in task.parameters if kinds.get(p) is Failures), None
        )
        self.feedback_param = next(
            (p for p in task.parameters if kinds.get(p) is Feedback), None
        )
        self.context_param = next(
            (p for p in task.parameters if kinds.get(p) is Context), None
        )
        self.runner = task.runner
        if self.runner is not None and (self.feedback_param or self.context_param):
            raise TypeError(
                f"{task.name}: a program cannot receive vf.Context or vf.Feedback"
            )
        special = {self.failures_param, self.feedback_param, self.context_param}
        self.from_tasks = [
            p
            for p in task.parameters
            if p in flow_tasks and p != task.name and p not in special
        ]
        for p in self.from_tasks:
            if p in task.secrets:
                raise TypeError(f"{task.name}: {p} is both a task and a secret")
        self.from_params = [
            p
            for p in task.parameters
            if p not in self.from_tasks and p not in task.secrets and p not in special
        ]
        self.inner = self._inner(task, flow_tasks)
        self.wait = task.wait if isinstance(task, _WaitTask) else None
        self.asks = task.asks if isinstance(task, _AskTask) else None
        self.shell = task.shell if isinstance(task, _ShellTask) else None
        self.map = self._mapping(task.mapping) if task.mapping else None
        self.spawned = self._spawning(task) if task.spawned_by else None
        self.after_any = self._tasks_of("any_of")
        self.after_changed = [d for group in self._tasks_of("changed") for d in group]
        self.after_verified = [d for group in self._tasks_of("verified") for d in group]
        self.tests = [c for c in task.conditions if c.test is not None]
        self.conditions = [c.name for c in self.tests]
        # The tasks whose outputs the ``vf.when`` functions read.
        self.tested = [p for c in self.tests for p in c.tasks if p in flow_tasks]
        optional = {d for group in self.after_any for d in group}
        # Reading a task makes this one wait for it, unless one of several is
        # enough.
        read = self.from_tasks + self.tested
        self.after = list(
            dict.fromkeys([d for d in read if d not in optional] + task.depends_on)
        )
        # A mapped task has one element of the list in place of the list.
        visible = [d for d in self.after if self.map is None or d != self.map.over]
        visible += [d for d in optional if d not in visible]
        if self.map is not None:
            visible.append(self.map.item)
        if self.spawned is not None:
            visible.append(self.spawned.item)
        for verifier in task.verifiers:
            for seen in verifier.sees:
                if seen not in visible:
                    raise TypeError(
                        f"{task.name}: verifier `{verifier.name}` sees `{seen}`,"
                        " which the task does not run after"
                    )
        # With what Annotated adds to a type, such as the limits of a number.
        hints = typing.get_type_hints(task.fn, include_extras=True)
        self.inputs = {
            p: _adapter(hints.get(p))
            for p in task.parameters
            if p not in task.secrets and p not in special
        }
        self.test_inputs = [self._test_inputs(c) for c in self.tests]
        needed = [*self.after, *self.after_changed, *self.after_verified]
        for d in optional.difference(needed):
            self._check_takes_none(task.name, d, self.inputs)
            for test, adapters in zip(self.tests, self.test_inputs, strict=True):
                self._check_takes_none(f"condition `{test.name}`", d, adapters)
        returned = hints.get("return")
        # What says that it is not ready yet is never the output.
        self.output = _adapter(_without_none(returned) if self.asks else returned)
        own_type = any(v.own_type for v in task.verifiers)
        self.returns = None if own_type else _shape.returned(self.output)
        self.reads = self._reads()
        # With vf.schema an output that breaks the hint is a rejection instead
        # of an error.
        self.checks_output = not any(v.schema for v in task.verifiers)

    @staticmethod
    def _inner(task: Task, flow_tasks: set[str]) -> _InnerSpec | None:
        if not isinstance(task, _FlowTask):
            return None
        for name in task.tasks_read:
            if name not in flow_tasks:
                raise TypeError(
                    f"{task.name} reads {name}, which is not a task of the same flow"
                )
        constants = _json_text(task.constants, f"the parameters of {task.name}")
        return _InnerSpec(task.flow, task.result, list(task.sources.items()), constants)

    def _tasks_of(self, kind: str) -> list[list[str]]:
        return [c.tasks for c in self.task.conditions if c.kind == kind]

    def run_params(self) -> dict[str, bool]:
        """The run parameters that the body and the ``vf.when`` functions read, and
        whether each one has to be given."""
        needed = {p: self.task.parameters[p] for p in self.from_params}
        for condition in self.tests:
            assert condition.test is not None
            for p, parameter in inspect.signature(condition.test).parameters.items():
                if p not in self.tested:
                    has_default = parameter.default is not inspect.Parameter.empty
                    needed[p] = needed.get(p, False) or not has_default
        return needed

    def _test_inputs(
        self, condition: Condition
    ) -> dict[str, pydantic.TypeAdapter[Any] | None]:
        """How each parameter of a ``vf.when`` function is checked, by its own
        hint or by the one the task gives to the same value."""
        assert condition.test is not None
        hints = typing.get_type_hints(condition.test, include_extras=True)
        adapters: dict[str, pydantic.TypeAdapter[Any] | None] = {}
        elements = [m.item for m in (self.map, self.spawned) if m is not None]
        for p in condition.tasks:
            if p == self.name or (p in elements and p not in self.tested):
                raise TypeError(
                    f"{self.name}: condition `{condition.name}` reads `{p}`, which is"
                    " neither another task of the flow nor a run parameter"
                )
            if p in hints:
                adapters[p] = _adapter(hints[p])
            else:
                is_read = p in self.from_tasks or p in self.from_params
                adapters[p] = self.inputs[p] if is_read else None
        return adapters

    def _reads(self) -> list[tuple[str, str]]:
        """What the body and the ``vf.when`` functions expect from each task,
        for the inputs with a type hint that says it."""
        if isinstance(self.task, _FlowTask):
            schemas = [(p, s) for p in self.from_tasks for s in self._shapes(p)]
        else:
            schemas = []
        inputs = [(p, self.inputs[p]) for p in self.from_tasks]
        if self.map is not None:
            inputs.append((self.map.item, self.inputs[self.map.item]))
        for adapters in self.test_inputs:
            # The name stands for the element there, and here for the list.
            inputs += [
                (p, adapter)
                for p, adapter in adapters.items()
                if p in self.tested and (self.map is None or p != self.map.item)
            ]
        for p, adapter in inputs:
            schema = _shape.read(adapter)
            if schema is not None:
                schemas.append((p, schema))
        return schemas

    def _shapes(self, p: str) -> list[str]:
        """What is expected from parameter ``p``, by the task itself or, for a
        flow, by each of its tasks that read it."""
        if not isinstance(self.task, _FlowTask):
            schema = _shape.read(self.inputs[p])
            return [] if schema is None else [schema]
        return [
            schema
            for inside, source in self.task.sources.items()
            if source == p
            for spec in self.task.flow._specs
            if inside in spec.from_params
            for schema in spec._shapes(inside)
        ]

    @staticmethod
    def _check_takes_none(
        reader: str, dep: str, adapters: dict[str, pydantic.TypeAdapter[Any] | None]
    ) -> None:
        """Refuses a parameter for one of several tasks that cannot be None."""
        adapter = adapters.get(dep)
        if adapter is None:
            return
        try:
            adapter.validate_python(None)
        except pydantic.ValidationError:
            raise TypeError(
                f"{reader}: `{dep}` is None when another task of vf.any_of comes"
                " first, so its type has to allow it"
            ) from None

    # The engine calls this from one of its own threads, like ``call``.
    def holds(  # pragma: no cover
        self, index: int, inputs: str, params: str
    ) -> bool:
        """Whether condition ``index`` is true of the inputs and the run
        parameters, given as JSON text. Called by the engine."""
        values = {**json.loads(params), **json.loads(inputs)}
        kwargs = _checked(self.test_inputs[index], values)
        condition = self.tests[index]
        assert condition.test is not None
        result = condition.test(**kwargs)
        if not isinstance(result, bool):
            raise TypeError(f"it returned {type(result).__name__}, not True or False")
        return result

    def _mapping(self, mapping: _Map) -> _MapSpec:
        """Finds the parameter that takes the element and leaves it out of
        the ones read from tasks and from the run."""
        name, over = self.task.name, mapping.over
        if mapping.item is None and over in self.from_tasks:
            raise TypeError(
                f"{name} maps over {over}, so each instance gets one element and"
                f" never the list. Rename the parameter {over}, or pass"
                f" item={over!r} when it is the one for the element"
            )
        item = self._item(mapping.item, [over], f"maps over {over}")
        return _MapSpec(over, item, mapping.tolerate, mapping.key is not None)

    def _spawning(self, task: Task) -> _SpawnedSpec:
        by = task.spawned_by
        item = self._item(task.item, [], f"is spawned by {', '.join(by)}")
        return _SpawnedSpec(by, item, task.tolerate)

    def _item(self, item: str | None, also: list[str], what: str) -> str:
        """The parameter that takes the element, ``item`` or the only one it
        could be, left out of the ones read from tasks and from the run."""
        name = self.task.name
        if item is None:
            if len(self.from_params) != 1:
                found = ", ".join(self.from_params) or "none"
                raise TypeError(
                    f"{name} {what} and needs to know which parameter gets"
                    f" the element. Pass item=, since the ones it could be are {found}"
                )
            (item,) = self.from_params
        elif item not in self.from_params and item not in also:
            raise TypeError(
                f"{name}: {item} cannot get the element, since it already gets"
                " something else"
            )
        self.from_params = [p for p in self.from_params if p != item]
        self.from_tasks = [p for p in self.from_tasks if p != item]
        return item

    # The engine calls this from one of its own threads, like ``call``.
    def instance_key(self, element: str) -> str:  # pragma: no cover
        """The key of an element, given as JSON text. Called by the engine."""
        assert self.map is not None
        assert self.task.mapping is not None and self.task.mapping.key is not None
        value = json.loads(element)
        adapter = self.inputs[self.map.item]
        if adapter is not None:
            value = adapter.validate_python(value)
        key = self.task.mapping.key(value)
        if not isinstance(key, str):
            raise TypeError(f"it returned {type(key).__name__} and not str")
        return key

    # The engine calls this from one of its own threads, which coverage
    # cannot trace, so it only hands the work to threads that it can.
    def call(  # pragma: no cover
        self,
        inputs: str,
        params: str,
        secrets: dict[str, _core.Secret],
        failures: str,
        feedback: str,
        task_log: _core.TaskLog,
        attempt: _core.Attempt,
    ) -> concurrent.futures.Future[str]:
        """Starts the body and returns its future. Called by the engine.

        An ``async def`` body runs on the shared loop and a timeout or a cancel
        stops it. A plain body runs on a daemon thread of its own, so one that
        outlives its timeout neither blocks the engine nor keeps Python from
        exiting.
        """
        arguments = (
            inputs,
            params,
            secrets,
            failures,
            feedback,
            task_log,
            attempt,
        )
        if self.is_async:
            loop = _event_loop()
            return asyncio.run_coroutine_threadsafe(self._run_async(*arguments), loop)
        future: concurrent.futures.Future[str] = concurrent.futures.Future()
        threading.Thread(
            target=self._run_plain,
            args=(future, *arguments),
            name=f"vetflow {self.name}",
            daemon=True,
        ).start()
        return future

    async def _run_async(
        self,
        inputs: str,
        params: str,
        secrets: dict[str, _core.Secret],
        failures: str,
        feedback: str,
        task_log: _core.TaskLog,
        attempt: _core.Attempt,
    ) -> str:
        # Each asyncio task has its own copy of the context, so this reaches
        # only the coroutines of this attempt.
        _current_log.set(task_log)
        kwargs = self._arguments(inputs, params, secrets, failures, feedback, attempt)
        return self._output(await self.task.fn(**kwargs))

    def _run_plain(
        self,
        future: concurrent.futures.Future[str],
        inputs: str,
        params: str,
        secrets: dict[str, _core.Secret],
        failures: str,
        feedback: str,
        task_log: _core.TaskLog,
        attempt: _core.Attempt,
    ) -> None:
        if not future.set_running_or_notify_cancel():
            return
        _current_log.set(task_log)
        try:
            kwargs = self._arguments(
                inputs, params, secrets, failures, feedback, attempt
            )
            future.set_result(self._output(self.task.fn(**kwargs)))
        except BaseException as err:
            future.set_exception(err)

    # Called from an engine thread, like ``call``.
    def read_output(  # pragma: no cover
        self, output: str
    ) -> concurrent.futures.Future[str]:
        """Checks what a program gave against the return hint, on a thread, and
        returns the future of what to store. Called by the engine."""
        future: concurrent.futures.Future[str] = concurrent.futures.Future()

        def read() -> None:
            try:
                future.set_result(self._output(json.loads(output)))
            except BaseException as err:
                future.set_exception(err)

        threading.Thread(target=read, name=f"vetflow {self.name}", daemon=True).start()
        return future

    # Called from an engine thread, like ``call``.
    def verify(  # pragma: no cover
        self, index: int, output: str, inputs: str, calls: _core.Calls
    ) -> concurrent.futures.Future[_Said]:
        """Starts verifier ``index`` on the output and inputs, as JSON text, on
        a daemon thread and returns its future, whether the output passes and what
        the verifier says about it. ``calls`` stores its calls to a model. Called by
        the engine.
        """
        future: concurrent.futures.Future[_Said] = concurrent.futures.Future()
        threading.Thread(
            target=self._run_verifier,
            args=(future, index, output, inputs, calls),
            name=f"vetflow {self.name} verifier",
            daemon=True,
        ).start()
        return future

    def _run_verifier(
        self,
        future: concurrent.futures.Future[_Said],
        index: int,
        output: str,
        inputs: str,
        calls: _core.Calls,
    ) -> None:
        if not future.set_running_or_notify_cancel():
            return
        try:
            check = _Check(json.loads(output), self.output, json.loads(inputs), calls)
            said = self.task.verifiers[index].fn(check)
            future.set_result((said is None or isinstance(said, Note), said))
        except BaseException as err:
            future.set_exception(err)

    def _arguments(
        self,
        inputs: str,
        params: str,
        secrets: dict[str, _core.Secret],
        failures: str,
        feedback: str,
        attempt: _core.Attempt,
    ) -> dict[str, Any]:
        """The keyword arguments of the body, checked against its type hints."""
        values = {**json.loads(params), **json.loads(inputs)}
        kwargs: dict[str, Any] = dict(secrets)
        if self.failures_param:
            kwargs[self.failures_param] = Failures(json.loads(failures))
        if self.feedback_param:
            kwargs[self.feedback_param] = Feedback(json.loads(feedback))
        if self.context_param:
            kwargs[self.context_param] = Context(attempt)
        return kwargs | _checked(self.inputs, values)

    def _output(self, result: Any) -> str:
        """The body's result as JSON text, in the shape of its return hint.
        A result that breaks the hint is an error, or with ``vf.schema`` is
        stored as it is for the verifier to reject."""
        if self.asks is not None and not result:
            # Not ready yet.
            return "null"
        if self.output is not None:
            try:
                result = self.output.dump_python(self.output.validate_python(result))
            except pydantic.ValidationError as err:
                if self.checks_output:
                    raise TypeError(f"output {_first_error(err)}") from None
        return _json_text(result, "output")


def _json_text(value: Any, what: str) -> str:
    """``value`` as JSON text, refusing what would come back as something else.

    JSON has no NaN or infinity, and the store reads integers beyond 64 bits as
    floats, so all of them fail here instead of changing on the way.
    """
    plain = to_jsonable_python(value)
    if _has_huge_int(plain):
        raise ValueError(f"cannot store {what} with an integer beyond 64 bits")
    try:
        return json.dumps(plain, allow_nan=False)
    except ValueError:
        raise ValueError(
            f"cannot store {what} with NaN or infinity, JSON has neither"
        ) from None


def _has_huge_int(value: Any) -> bool:
    """Whether plain JSON data holds an int no 64-bit integer type can carry."""
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, int) and not -(2**63) <= item < 2**64:
            return True
        if isinstance(item, dict):
            pending.extend(item.values())
        elif isinstance(item, list):
            pending.extend(item)
    return False


_loop: asyncio.AbstractEventLoop | None = None
_loop_lock = threading.Lock()


def _event_loop() -> asyncio.AbstractEventLoop:  # pragma: no cover
    """The one event loop, on its own thread, that runs every ``async def`` task.

    Called from an engine thread that coverage cannot trace, like ``call``.
    """
    global _loop
    with _loop_lock:
        if _loop is None:
            loop = asyncio.new_event_loop()
            threading.Thread(
                target=loop.run_forever, name="vetflow-async", daemon=True
            ).start()
            _loop = loop
        return _loop


def _adapter(hint: Any) -> pydantic.TypeAdapter[Any] | None:
    if hint is None or hint is Any:
        return None
    return pydantic.TypeAdapter(hint)


def _without_none(hint: Any) -> Any:
    """``str`` for ``str | None``, and any other hint as it is."""
    if typing.get_origin(hint) not in (types.UnionType, typing.Union):
        return hint
    options = [option for option in typing.get_args(hint) if option is not type(None)]
    return typing.Union[tuple(options)]  # noqa: UP007


def _checked(
    adapters: dict[str, pydantic.TypeAdapter[Any] | None], values: dict[str, Any]
) -> dict[str, Any]:
    """The values the parameters take, each checked against its type hint. One
    without a value is left out, so that the function's default applies."""
    kwargs = {}
    for p, adapter in adapters.items():
        if p not in values:
            continue
        try:
            kwargs[p] = adapter.validate_python(values[p]) if adapter else values[p]
        except pydantic.ValidationError as err:
            raise TypeError(f"input `{p}` {_first_error(err)}") from None
    return kwargs


def _first_error(err: pydantic.ValidationError) -> str:
    first = err.errors(include_url=False)[0]
    where = ".".join(str(part) for part in first["loc"])
    more = err.error_count() - 1
    text = f"at {where}: {first['msg']}" if where else first["msg"]
    return text + (f" (and {more} more)" if more else "")


def _version(
    fn: Callable[..., Any], verifiers: list[Verifier], runner: Runner | None
) -> str:
    """The task's cache version, from its source, its verifiers and its runner, so
    changing a check also gives the output a fresh run."""
    if not verifiers and runner is None:
        return _code_hash(fn)
    parts = [_code_hash(fn)] + [f"{v.name}:{v.key}" for v in verifiers]
    if runner is not None:
        parts.append(f"runner:{runner._key()}")
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()[:16]
