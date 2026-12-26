from collections.abc import Callable
from concurrent.futures import Future
from os import PathLike
from typing import Protocol, final

__version__: str

class BudgetExceeded(Exception): ...

@final
class Secret:
    def expose(self) -> str: ...

class TaskLog:
    def write(self, line: str) -> None: ...

class Calls:
    def begin(self, name: str, request: str) -> str | OpenStep: ...

class Attempt:
    def spawn(self, task: str, input: str) -> None: ...
    def end_schedule(self) -> None: ...
    def output_of(self, run_id: str, task: str) -> str: ...
    def take_turn(self, pool: _PoolSpec) -> Turn: ...
    def take_turn_later(self, pool: _PoolSpec, done: Future[Turn]) -> None: ...
    def begin(self, name: str, request: str) -> str | OpenStep: ...

class Turn:
    def leave(self) -> None: ...

class OpenStep:
    def record_usage(
        self, input_tokens: int, output_tokens: int, cost: float | None
    ) -> None: ...
    def succeed(self, answer: str) -> str: ...
    def fail(self, error: str) -> None: ...

class _SecretRef(Protocol):
    kind: str
    location: str
    account: str | None
    version: str | None

class _PoolSpec(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def slots(self) -> int | None: ...
    @property
    def starts(self) -> int | None: ...
    @property
    def per(self) -> float: ...

class _BudgetSpec(Protocol):
    @property
    def tokens(self) -> int | None: ...
    @property
    def cost(self) -> float | None: ...
    @property
    def seconds(self) -> float | None: ...
    @property
    def steps(self) -> int | None: ...

class _MapSpec(Protocol):
    @property
    def over(self) -> str: ...
    @property
    def item(self) -> str: ...
    @property
    def tolerate(self) -> int: ...
    @property
    def keyed(self) -> bool: ...

class _SpawnedSpec(Protocol):
    @property
    def by(self) -> list[str]: ...
    @property
    def item(self) -> str: ...
    @property
    def tolerate(self) -> int: ...

class _InnerSpec(Protocol):
    @property
    def flow(self) -> _FlowSpec: ...
    @property
    def result(self) -> str: ...
    @property
    def sources(self) -> list[tuple[str, str]]: ...
    @property
    def constants(self) -> str: ...

class _TaskSpec(Protocol):
    name: str
    after: list[str]
    after_any: list[list[str]]
    after_changed: list[str]
    after_verified: list[str]
    conditions: list[str]
    returns: str | None
    reads: list[tuple[str, str]]
    retries: int
    retry_delay: float | None
    timeout: float | None
    pool: _PoolSpec | None
    budget: _BudgetSpec | None
    cache: bool
    version: str
    secrets: list[tuple[str, _SecretRef]]
    run_if: str
    verifiers: list[str]
    on_reject: tuple[str, int]
    labels: list[str]
    removes: list[str]
    sends_to: list[str] | None
    verifiers_send_to: list[str]
    map: _MapSpec | None
    spawned: _SpawnedSpec | None
    inner: _InnerSpec | None
    def holds(self, index: int, inputs: str) -> bool: ...
    def instance_key(self, element: str) -> str: ...
    def call(
        self,
        inputs: str,
        params: str,
        secrets: dict[str, Secret],
        failures: str,
        feedback: str,
        task_log: TaskLog,
        attempt: Attempt,
    ) -> Future[str]: ...
    def verify(
        self, index: int, output: str, inputs: str, calls: Calls
    ) -> Future[str | None]: ...

class _PolicySpec(Protocol):
    @property
    def label(self) -> str: ...
    @property
    def to(self) -> tuple[str, ...] | None: ...

class _AfterSpec(Protocol):
    @property
    def flow(self) -> str: ...
    @property
    def project(self) -> str | None: ...
    @property
    def outcome(self) -> str: ...
    @property
    def count(self) -> int: ...
    @property
    def delay(self) -> float: ...

class _ScheduleSpec(Protocol):
    @property
    def cron(self) -> str | None: ...
    @property
    def at(self) -> str | None: ...
    @property
    def every(self) -> float | None: ...
    @property
    def since(self) -> str: ...
    @property
    def after(self) -> _AfterSpec | None: ...
    @property
    def event(self) -> str | None: ...
    @property
    def tz(self) -> str: ...
    @property
    def params(self) -> str: ...
    @property
    def overlap(self) -> str | None: ...
    @property
    def interval(self) -> bool: ...
    @property
    def until(self) -> str | None: ...
    @property
    def max_runs(self) -> int | None: ...
    @property
    def until_succeeded(self) -> int | None: ...

class _BackfillSpec(Protocol):
    @property
    def start(self) -> str: ...
    @property
    def end(self) -> str: ...
    @property
    def every(self) -> str: ...
    @property
    def tz(self) -> str: ...
    @property
    def params(self) -> str: ...
    @property
    def parallel(self) -> int: ...
    @property
    def force(self) -> bool: ...

class _FlowSpec(Protocol):
    project: str
    name: str
    max_parallel: int
    max_instances: int
    budget: _BudgetSpec | None
    policies: list[_PolicySpec]
    _specs: list[_TaskSpec]
    _schedules: list[_ScheduleSpec]
    _on_success: Callable[..., Future[None]] | None
    _on_failure: Callable[..., Future[None]] | None

def run(
    flow: _FlowSpec,
    params: str,
    store: str | PathLike[str] | None,
    run_id: str | None = None,
) -> tuple[str, str, list[tuple[str, str]], str]: ...
def replay(
    flow: _FlowSpec,
    run_id: str,
    start: str | None,
    live: bool,
    store: str | PathLike[str] | None,
) -> tuple[str, str, list[tuple[str, str]], str]: ...
def backfill(
    flow: _FlowSpec, spec: _BackfillSpec, store: str | PathLike[str] | None
) -> list[tuple[str, str, str, str]]: ...
def serve(
    flows: list[_FlowSpec],
    store: str | PathLike[str] | None,
    max_runs: int | None,
    metrics: str | None,
) -> None: ...
def send_event(
    project: str,
    name: str,
    data: str,
    actor: str,
    store: str | PathLike[str] | None,
) -> None: ...
def cli(args: list[str]) -> int: ...
def to_mermaid(flow: _FlowSpec) -> str: ...
def read_secret(source: _SecretRef) -> Secret: ...
