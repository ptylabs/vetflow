"""Trying the code of a task, as it is now, against earlier runs of its flow."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from vetflow import _core
from vetflow._budget import Budget
from vetflow._flow import Flow, Task


@dataclass(frozen=True)
class Side:
    """How the task went in one run.

    ``accepted`` says whether it ended well, and ``rejections`` how many outputs were
    rejected on the way. ``reason`` is why it failed, and ``used`` has the ``tokens``,
    the ``cost``, the ``steps`` and the ``time_ms`` of its calls and attempts.
    """

    accepted: bool
    rejections: int
    output: Any
    reason: str | None
    used: dict[str, Any]


@dataclass(frozen=True)
class Tried:
    """An earlier run, with how the task went ``before`` and how it goes ``now``.

    ``new_run`` is the run that tried it. Both are None when it was not tried.
    """

    run: str
    before: Side
    new_run: str | None
    now: Side | None


@dataclass(frozen=True)
class Trial:
    """What came out of ``vf.trial``, with the newest run first in ``tried``.

    ``stopped`` says why it ended before all of them, when its budget was used up.
    """

    task: str
    tried: list[Tried]
    stopped: str | None

    @property
    def better(self) -> list[Tried]:
        """The runs where the output is accepted now and was not before."""
        return [
            tried
            for tried in self.tried
            if tried.now and tried.now.accepted and not tried.before.accepted
        ]

    @property
    def worse(self) -> list[Tried]:
        """The runs where the output was accepted before and is not now."""
        return [
            tried
            for tried in self.tried
            if tried.now and tried.before.accepted and not tried.now.accepted
        ]

    def __str__(self) -> str:
        done = [tried for tried in self.tried if tried.now]
        if not done and self.stopped is None:
            lines = [f"{_count(self.tried)} to try {self.task} on", ""]
            return "\n".join(lines + _table([t.before for t in self.tried], []))
        lines = [f"{_count(done)} tried from {self.task}", ""]
        lines += _table([t.before for t in done], [t.now for t in done if t.now])
        for name, runs in [("better", self.better), ("worse", self.worse)]:
            lines += ["", f"{name}, {_count(runs)}"]
            lines += [f"  {tried.run} -> {tried.new_run}" for tried in runs]
        if self.stopped is not None:
            left = [tried for tried in self.tried if not tried.now]
            lines += ["", f"{_count(left)} not tried, {self.stopped}"]
        return "\n".join(lines)


def trial(
    flow: Flow,
    start: Task | str,
    *,
    last: int = 20,
    runs: Iterable[str] | None = None,
    budget: Budget | None = None,
    fresh: bool = False,
    with_the_rest: bool = False,
    parallel: int = 4,
    only_look: bool = False,
    store: str | os.PathLike[str] | None = None,
) -> Trial:
    """Runs the task ``start`` again, with the code it has now, in earlier runs of the
    flow, and says where its output got better and where it got worse.

    It takes the ``last`` runs that got to run the task, whether it went well or not, or
    those with the ids in ``runs``. The tasks before it keep what they returned, and
    those after it only run with ``with_the_rest``. A call whose request is the same as
    before takes the answer it got then, unless ``fresh``, and the others are made for
    real. They stop when all of them together reach ``budget``.

    With ``only_look`` nothing runs, and the result has the runs it would take with what
    they used, which is the best guess of what the trial will. The earlier runs never
    change, and no schedule, statistic or cache counts the new ones.

    Limit: nobody is asked to approve anything, so an output that its verifiers accept
    and that waits for a person counts as accepted.
    """
    if last < 1 or parallel < 1:
        raise ValueError("last and parallel must be at least 1")
    task = start.name if isinstance(start, Task) else start
    chosen = None if runs is None else list(runs)
    if chosen == []:
        raise ValueError("runs needs at least one id")
    spec: _core._TrialSpec = {
        "task": task,
        "last": last,
        "runs": chosen,
        "fresh": fresh,
        "with_the_rest": with_the_rest,
        "budget": budget,
        "parallel": parallel,
        "only_look": only_look,
    }
    report = json.loads(_core.trial(flow, spec, store))
    return Trial(task, [_tried(**t) for t in report["tried"]], report["stopped"])


def _tried(run: str, before: dict[str, Any], now: list[Any] | None) -> Tried:
    new_run, side = now or (None, None)
    return Tried(run, Side(**before), new_run, Side(**side) if side else None)


def _count(runs: list[Tried]) -> str:
    return "1 run" if len(runs) == 1 else f"{len(runs)} runs"


def _table(before: list[Side], now: list[Side]) -> list[str]:
    """A line for each number, with a column for what there was and one for now."""
    columns = [_numbers(side) for side in (before, now) if side]
    names = ["before", "now"][: len(columns)]
    lines = [f"{'':10}" + "".join(f"{name:>10}" for name in names)]
    for number in columns[0] if columns else []:
        values = "".join(f"{column[number]:>10}" for column in columns)
        lines.append(f"{number:10}{values}")
    return lines


def _numbers(sides: list[Side]) -> dict[str, str]:
    accepted = sum(side.accepted for side in sides)
    return {
        "accepted": str(accepted),
        "failed": str(len(sides) - accepted),
        "rejected": str(sum(side.rejections for side in sides)),
        "tokens": str(sum(side.used["tokens"] for side in sides)),
        "cost": f"{sum(side.used['cost'] for side in sides):.4g}",
        "time": f"{sum(side.used['time_ms'] for side in sides) / 1000:.1f} s",
    }
