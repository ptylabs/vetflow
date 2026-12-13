"""Durable, verifiable task orchestration. Rust core, Python API, no server.

Declare tasks with ``@vf.task``, put them in a ``vf.Flow`` and run it with
``vf.run``. Every state change is stored in one SQLite file, so a run that
stops halfway can be resumed with ``vf.resume``.
"""

from vetflow._core import __version__
from vetflow._flow import Flow, Report, Task, resume, run, task

__all__ = ["Flow", "Report", "Task", "__version__", "resume", "run", "task"]
