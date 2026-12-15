"""Tasks, flows and runs, on top of the Rust engine in ``vetflow._core``.

A task is a plain function. A parameter named like another task of the flow
receives that task's output and makes it a dependency. A parameter named like
one of the task's secrets receives it as a ``Secret``. Any other parameter
comes from the run parameters given to ``run``. Values travel between tasks
as JSON, and the type hints of each function decide how its inputs are
converted and how its output is checked.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import hashlib
import inspect
import json
import os
import signal
import sys
import threading
import typing
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import pydantic
from pydantic_core import to_jsonable_python

from vetflow import _core
from vetflow.secret import SecretRef

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib


RunIf = Literal["all_succeeded", "all_done", "any_failed"]

# The log of the attempt running in this thread or this asyncio task.
_current_log: contextvars.ContextVar[_core.TaskLog | None] = contextvars.ContextVar(
    "vetflow_log", default=None
)


def log(message: object) -> None:
    """Adds ``message`` to the log of the task attempt that is running, which
    ``vetflow logs`` shows. The task's secrets are replaced in it before it
    is saved. Outside a task, as when a test calls the function directly, it
    prints the message to stderr instead.

    Limit: it finds the attempt through a context variable, so a thread the
    task starts itself writes to stderr unless it runs in a copy of the
    context, as ``contextvars.copy_context().run`` gives."""
    task_log = _current_log.get()
    if task_log is None:
        print(message, file=sys.stderr)
    else:
        task_log.write(str(message))


class Failures(dict[str, str]):
    """The dependencies of a task that did not succeed, by name, each with its
    state and the reason, such as ``failed: disk full``. A task receives it
    in a parameter annotated with this type. It is only ever non-empty for a
    task with ``run_if="all_done"`` or ``run_if="any_failed"``."""

    __module__ = "vetflow"


class Task:
    """A function registered as a task. Calling it still runs the function."""

    def __init__(
        self,
        fn: Callable[..., Any],
        *,
        name: str | None = None,
        cache: bool = False,
        retries: int = 0,
        retry_delay: float | None = None,
        timeout: float | None = None,
        version: str | None = None,
        depends_on: Iterable[Task | str] = (),
        secrets: Mapping[str, SecretRef] | None = None,
        run_if: RunIf = "all_succeeded",
    ) -> None:
        self.fn = fn
        self.is_async = inspect.iscoroutinefunction(fn)
        self.name = name or fn.__name__
        self.cache = cache
        self.retries = retries
        self.retry_delay = retry_delay
        self.timeout = timeout
        self.version = version or _code_hash(fn)
        self.depends_on = [d.name if isinstance(d, Task) else d for d in depends_on]
        if run_if not in ("all_succeeded", "all_done", "any_failed"):
            raise ValueError(
                "run_if must be 'all_succeeded', 'all_done' or 'any_failed',"
                f" not {run_if!r}"
            )
        self.run_if = run_if
        self.parameters = inspect.signature(fn).parameters
        self.secrets = dict(secrets or {})
        for name in self.secrets:
            if name not in self.parameters:
                raise TypeError(
                    f"{self.name} declares the secret {name} but has no parameter"
                    " with that name"
                )

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self.fn(*args, **kwargs)

    def __repr__(self) -> str:
        return f"<vetflow task {self.name}>"


def task(
    fn: Callable[..., Any] | None = None,
    *,
    name: str | None = None,
    cache: bool = False,
    retries: int = 0,
    retry_delay: float | None = None,
    timeout: float | None = None,
    version: str | None = None,
    depends_on: Iterable[Task | str] = (),
    secrets: Mapping[str, SecretRef] | None = None,
    run_if: RunIf = "all_succeeded",
) -> Any:
    """Turns a function into a task, with ``@vf.task`` or ``@vf.task(...)``.

    ``cache`` reuses a stored output when the code, the inputs and the run
    parameters are the same. ``retries`` gives extra attempts after an
    error or a timeout, with ``timeout`` in seconds. ``retry_delay`` is the
    wait in seconds before the first retry, 0.2 unless set, and it doubles
    after each failure. ``version`` replaces the hash of the function's
    source in the cache key. ``depends_on`` adds tasks that must finish
    first without passing their output. ``secrets`` maps parameter names to
    sources from ``vf.secret``.

    ``run_if`` says when the task runs, given how its dependencies ended.
    ``"all_succeeded"`` is the default. ``"all_done"`` runs it once they all
    ended, whatever the result, as for cleaning up, and ``"any_failed"``
    only when at least one did not succeed, as for an alert. Inputs from a
    dependency that did not succeed are ``None``, and a parameter annotated
    with ``vf.Failures`` receives which ones did not and why.
    """

    def wrap(fn: Callable[..., Any]) -> Task:
        return Task(
            fn,
            name=name,
            cache=cache,
            retries=retries,
            retry_delay=retry_delay,
            timeout=timeout,
            version=version,
            depends_on=depends_on,
            secrets=secrets,
            run_if=run_if,
        )

    if fn is not None:
        return wrap(fn)
    return wrap


@dataclass(frozen=True)
class Report:
    """How a run ended. ``outputs`` holds the JSON output of each finished task."""

    run_id: str
    state: str
    tasks: dict[str, str]
    outputs: dict[str, Any]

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
_TASK_STATES = ["done", "failed", "skipped", "cancelled", "running", "pending"]


class RunFailed(Exception):
    """A run that did not succeed, raised by ``Report.raise_for_failure``.
    The report itself is in ``report``."""

    __module__ = "vetflow"

    def __init__(self, report: Report) -> None:
        self.report = report
        failed = [name for name, state in report.tasks.items() if state == "failed"]
        message = f"run {report.run_id} {report.state}"
        if failed:
            message += f" at {', '.join(failed)}"
        message += f", see `vetflow show {report.run_id}`"
        super().__init__(message)


class Flow:
    """A named set of tasks. Up to ``max_parallel`` of them run at once.

    The flow belongs to ``project``. Runs are listed by project, and two
    projects never share cached outputs, even with flows of the same name.
    By default it is the name in the nearest ``pyproject.toml`` above the file
    that creates the flow.
    """

    def __init__(
        self,
        name: str,
        tasks: Iterable[Task],
        *,
        max_parallel: int = 4,
        project: str | None = None,
    ) -> None:
        if project is None:
            project = _default_project(_caller_folder())
        self.project = project
        self.name = name
        self.tasks = list(tasks)
        self.max_parallel = max_parallel
        for t in self.tasks:
            if not isinstance(t, Task):
                raise TypeError(f"{t!r} is not a task, decorate it with @vf.task")
        names = {t.name for t in self.tasks}
        self._specs = [_Spec(t, names) for t in self.tasks]
        self._schedules: list[_Schedule] = []

    def schedule(
        self,
        cron: str,
        *,
        tz: str = "UTC",
        params: dict[str, Any] | None = None,
        on_overlap: Literal["skip", "wait", "allow"] = "skip",
    ) -> Flow:
        """Starts a run whenever ``cron`` comes due in the time zone ``tz``,
        while ``vf.serve`` runs the flow. ``params`` are the run parameters.

        ``on_overlap`` says what happens when the schedule comes due while
        the flow still has an unfinished run. ``"skip"`` lets that occurrence
        go, ``"wait"`` starts one run as soon as the flow is free, and
        ``"allow"`` starts a run anyway.

        The cron expression has five fields, or six when the first one is
        seconds. Returns the flow, so calls can be chained.
        """
        if on_overlap not in ("skip", "wait", "allow"):
            raise ValueError(
                f"on_overlap must be 'skip', 'wait' or 'allow', not {on_overlap!r}"
            )
        params = params or {}
        missing = self.missing_params(params)
        if missing:
            raise TypeError(
                f"the schedule of {self.name} lacks the run parameters"
                f" {', '.join(missing)}"
            )
        self._schedules.append(
            _Schedule(cron, tz, json.dumps(to_jsonable_python(params)), on_overlap)
        )
        return self

    def to_mermaid(self) -> str:
        """The flow as a Mermaid graph, one node per task in the order they
        were given and one arrow per dependency. GitHub, GitLab and many
        documentation sites draw it."""
        return _core.to_mermaid(self)

    def missing_params(self, params: dict[str, Any]) -> list[str]:
        """Run parameters some task needs that ``params`` does not give."""
        missing = []
        for spec in self._specs:
            for p in spec.from_params:
                needed = spec.task.parameters[p].default is inspect.Parameter.empty
                if needed and p not in params and p not in missing:
                    missing.append(p)
        return missing


def run(
    flow: Flow, *, store: str | os.PathLike[str] | None = None, **params: Any
) -> Report:
    """Runs the flow until it ends and returns how it went.

    Keyword arguments other than ``store`` are the run parameters. They are
    stored with the run, so they must be convertible to JSON. Without a
    ``store``, the run goes to the store every vetflow program on this machine
    shares, given by ``VETFLOW_STORE`` or kept in the user's data folder.
    """
    missing = flow.missing_params(params)
    if missing:
        raise TypeError(
            f"flow {flow.name} needs the run parameters {', '.join(missing)}"
        )
    return _run(flow, store, json.dumps(to_jsonable_python(params)), None)


def resume(
    flow: Flow, run_id: str, *, store: str | os.PathLike[str] | None = None
) -> Report:
    """Continues a run that stopped halfway, with the parameters it started with."""
    return _run(flow, store, "{}", run_id)


def _run(flow: Flow, store: Any, params: str, run_id: str | None) -> Report:
    run_id, state, tasks, outputs = _core.run(flow, params, store, run_id)
    return Report(run_id, state, dict(tasks), json.loads(outputs))


def serve(
    flows: Iterable[Flow],
    *,
    store: str | os.PathLike[str] | None = None,
    max_runs: int | None = None,
) -> None:
    """Keeps the flows going until Ctrl-C or SIGTERM.

    It starts a run whenever a schedule of a flow comes due, and continues
    the unfinished runs of these flows that no other process is executing,
    such as one left by a process that was killed. A schedule missed while
    nothing was serving starts one run at once. On Ctrl-C or SIGTERM it lets
    running tasks finish for up to 10 seconds, leaves the rest to be
    continued later and returns.

    ``max_runs`` limits how many runs execute at the same time, all flows
    together. Other runs that are due wait their turn. There is no limit by
    default.
    """
    if max_runs is not None and max_runs < 1:
        raise ValueError(f"max_runs must be at least 1, not {max_runs}")
    flows = list(flows)
    previous = _raise_on_sigterm()
    try:
        _core.serve(flows, store, max_runs)
    except (KeyboardInterrupt, _Terminated):
        pass
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)


class _Terminated(Exception):
    """Raised by the SIGTERM handler that ``serve`` installs."""


def _raise_on_sigterm() -> Any:
    """Makes SIGTERM stop ``serve`` cleanly, as Ctrl-C does, and returns the
    handler it replaced. Handlers can only be set from the main thread, so
    elsewhere SIGTERM keeps its usual effect and this returns ``None``."""

    def stop(signum: int, frame: Any) -> None:
        raise _Terminated

    try:
        return signal.signal(signal.SIGTERM, stop)
    except ValueError:
        return None


def _caller_folder() -> Path:
    """Folder of the file that created the flow, or the current folder when
    there is no file, as in an interactive session."""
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
class _Schedule:
    """What the Rust side reads from a schedule, with parameters in JSON."""

    cron: str
    tz: str
    params: str
    overlap: str


class _Spec:
    """What the Rust side reads from a task: its options, secrets and
    ``call``."""

    def __init__(self, task: Task, flow_tasks: set[str]) -> None:
        self.task = task
        self.name = task.name
        self.retries = task.retries
        self.retry_delay = task.retry_delay
        self.timeout = task.timeout
        self.cache = task.cache
        self.version = task.version
        self.run_if = task.run_if
        self.is_async = task.is_async
        self.secrets = list(task.secrets.items())
        hints = typing.get_type_hints(task.fn)
        # The parameter, if any, that receives the failed dependencies.
        self.failures_param = next(
            (p for p in task.parameters if hints.get(p) is Failures), None
        )
        self.from_tasks = [
            p
            for p in task.parameters
            if p in flow_tasks and p != task.name and p != self.failures_param
        ]
        for p in self.from_tasks:
            if p in task.secrets:
                raise TypeError(f"{task.name}: {p} is both a task and a secret")
        self.from_params = [
            p
            for p in task.parameters
            if p not in self.from_tasks
            and p not in task.secrets
            and p != self.failures_param
        ]
        self.after = self.from_tasks + [
            d for d in task.depends_on if d not in self.from_tasks
        ]
        self.inputs = {
            p: _adapter(hints.get(p))
            for p in task.parameters
            if p not in task.secrets and p != self.failures_param
        }
        self.output = _adapter(hints.get("return"))

    def call(
        self,
        inputs: str,
        params: str,
        secrets: dict[str, _core.Secret],
        failures: str,
        task_log: _core.TaskLog,
    ) -> str:
        """Runs the body of a plain task. Called by the engine with JSON text,
        the task's secrets, the dependencies that did not succeed and the
        attempt's log, on a thread of its own."""
        kwargs = self._arguments(inputs, params, secrets, failures)
        token = _current_log.set(task_log)
        try:
            return self._output(self.task.fn(**kwargs))
        finally:
            _current_log.reset(token)

    def call_async(
        self,
        inputs: str,
        params: str,
        secrets: dict[str, _core.Secret],
        failures: str,
        task_log: _core.TaskLog,
    ) -> concurrent.futures.Future[str]:
        """Starts the body of an ``async def`` task on the shared event loop
        and returns at once. The engine waits for the future, and cancels it
        on a timeout or a cancellation, which cancels the coroutine."""
        kwargs = self._arguments(inputs, params, secrets, failures)

        async def body() -> str:
            # Each asyncio task has its own copy of the context, so this
            # reaches only the coroutines of this attempt.
            _current_log.set(task_log)
            return self._output(await self.task.fn(**kwargs))

        return asyncio.run_coroutine_threadsafe(body(), _event_loop())

    def _arguments(
        self,
        inputs: str,
        params: str,
        secrets: dict[str, _core.Secret],
        failures: str,
    ) -> dict[str, Any]:
        """The keyword arguments of the body, checked against its type hints."""
        values = {**json.loads(params), **json.loads(inputs)}
        kwargs: dict[str, Any] = dict(secrets)
        if self.failures_param:
            kwargs[self.failures_param] = Failures(json.loads(failures))
        for p, adapter in self.inputs.items():
            if p not in values:
                continue  # the function's default applies
            try:
                kwargs[p] = adapter.validate_python(values[p]) if adapter else values[p]
            except pydantic.ValidationError as err:
                raise TypeError(f"input `{p}` {_first_error(err)}") from None
        return kwargs

    def _output(self, result: Any) -> str:
        """The body's result as JSON text, checked against its return hint."""
        if self.output is not None:
            try:
                result = self.output.dump_python(
                    self.output.validate_python(result), mode="json"
                )
            except pydantic.ValidationError as err:
                raise TypeError(f"output {_first_error(err)}") from None
        return json.dumps(to_jsonable_python(result))


_loop: asyncio.AbstractEventLoop | None = None
_loop_lock = threading.Lock()


def _event_loop() -> asyncio.AbstractEventLoop:
    """The event loop that runs every ``async def`` task of this process, on a
    thread of its own, started the first time it is needed. Sharing one loop
    lets many tasks wait on the network at once without a thread each."""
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


def _first_error(err: pydantic.ValidationError) -> str:
    first = err.errors(include_url=False)[0]
    where = ".".join(str(part) for part in first["loc"])
    more = err.error_count() - 1
    text = f"at {where}: {first['msg']}" if where else first["msg"]
    return text + (f" (and {more} more)" if more else "")


def _code_hash(fn: Callable[..., Any]) -> str:
    """Hash of the function's source, so editing a task invalidates its cache.

    Limit: only the function itself is hashed, not the helpers it calls. Pass
    ``version`` to invalidate the cache when one of those changes.
    """
    try:
        code = inspect.getsource(fn).encode()
    except (OSError, TypeError):
        code = fn.__code__.co_code
    return hashlib.sha256(code).hexdigest()[:16]
