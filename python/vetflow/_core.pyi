from os import PathLike
from typing import Protocol

__version__: str

class _TaskSpec(Protocol):
    name: str
    after: list[str]
    retries: int
    retry_delay: float | None
    timeout: float | None
    cache: bool
    version: str
    def call(self, inputs: str, params: str) -> str: ...

def run(
    project: str,
    name: str,
    max_parallel: int,
    tasks: list[_TaskSpec],
    params: str,
    store: str | PathLike[str] | None,
    run_id: str | None = None,
) -> tuple[str, str, list[tuple[str, str]], str]: ...
def cli(args: list[str]) -> int: ...
