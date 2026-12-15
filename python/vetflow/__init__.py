"""Durable, verifiable task orchestration. Rust core, Python API, no server.

Declare tasks with ``@vf.task``, put them in a ``vf.Flow`` and run it with
``vf.run``, or give flows a schedule and keep them going with ``vf.serve``.
Every state change is stored in one SQLite file, so a run that stops halfway
can be resumed with ``vf.resume`` or by the next ``vf.serve``.
"""

from vetflow import secret
from vetflow._core import Secret, __version__
from vetflow._flow import (
    Failures,
    Flow,
    Report,
    RunFailed,
    Task,
    log,
    resume,
    run,
    serve,
    task,
)

__all__ = [
    "Failures",
    "Flow",
    "Report",
    "RunFailed",
    "Secret",
    "Task",
    "__version__",
    "log",
    "resume",
    "run",
    "secret",
    "serve",
    "task",
]
