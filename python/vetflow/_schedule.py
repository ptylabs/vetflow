"""When the runs of a flow start, as ``Flow.schedule`` takes it."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from vetflow._flow import Flow

Outcome = Literal["succeeded", "failed", "ended"]


@dataclass(frozen=True)
class After:
    """Runs of another flow that start one, made with ``vf.after``."""

    __module__ = "vetflow"

    flow: str
    project: str | None
    outcome: Outcome
    count: int
    delay: float


def after(
    flow: Flow | str,
    *,
    outcome: Outcome = "succeeded",
    count: int = 1,
    delay: float | timedelta = 0,
    project: str | None = None,
) -> After:
    """For the ``after`` of ``Flow.schedule``, a run for each run of ``flow``.

    ``outcome`` is how those runs have to end, ``"ended"`` for any way. ``count``
    starts one run for every so many of them, and ``delay``, in seconds or a
    ``timedelta``, waits that long after the last one ends. A flow given by name is
    looked for in the project of the schedule, unless ``project`` says another.
    """
    if outcome not in ("succeeded", "failed", "ended"):
        raise ValueError(
            f"outcome must be 'succeeded', 'failed' or 'ended', not {outcome!r}"
        )
    if not isinstance(count, int) or count < 1:
        raise ValueError(f"count must be at least 1, not {count!r}")
    name = flow if isinstance(flow, str) else flow.name
    if not isinstance(flow, str):
        project = project or flow.project
    return After(name, project, outcome, count, seconds("delay", delay))


def seconds(option: str, time: float | timedelta) -> float:
    """A length of time in seconds, which cannot be negative."""
    number = time.total_seconds() if isinstance(time, timedelta) else time
    if not (number >= 0 and math.isfinite(number)):
        raise ValueError(f"{option} must be 0 or more, not {time!r}")
    return number


@dataclass(frozen=True)
class ScheduleSpec:
    """What the Rust side reads from a schedule, with parameters in JSON. One of
    ``cron``, ``at``, ``every``, ``after``, ``event`` and ``files`` is set.
    """

    cron: str | None
    at: str | None
    every: float | None
    since: str
    after: After | None
    event: str | None
    files: str | None
    settle: float
    tz: str
    params: str
    overlap: str | None
    interval: bool
    until: str | None
    max_runs: int | None
    until_succeeded: int | None


def moment(at: datetime | str | None) -> str | None:
    """A single time as the text that the Rust side reads."""
    return at.isoformat() if isinstance(at, datetime) else at
