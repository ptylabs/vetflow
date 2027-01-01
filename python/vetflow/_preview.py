"""Looking at what a flow sends to the outside world before it sends it."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Any

from vetflow import _core
from vetflow._flow import Flow, Report, _json_text, _report

_Store = str | os.PathLike[str] | None


@dataclass(frozen=True)
class PreviewedCall:
    """A call that a task, or one of its verifiers, was about to make.

    ``step`` is the name of the step, as ``judge/ask`` for the one of a verifier, and
    ``returns`` is the name of the type its answer has to be of, if it has one.
    ``budgets`` has the limits that count for the call and what is used of each.
    """

    task: str
    step: str
    request: Any
    returns: str | None
    budgets: list[dict[str, Any]]

    def __str__(self) -> str:
        lines = [f"{self.task} calls {self.step}"]
        if self.returns is not None:
            lines.append(f"  the answer has to be {self.returns}")
        for budget in self.budgets:
            owner = f"of {budget['task']}" if budget["task"] else "of the run"
            limits = {k: v for k, v in budget["limits"].items() if v is not None}
            spent = [
                f"{budget['used'][name]} of {limit} {name}"
                for name, limit in limits.items()
            ]
            lines.append(f"  used of the budget {owner}, {', '.join(spent)}")
        return "\n".join([*lines, _indented(self.request)])


@dataclass(frozen=True)
class MadeCall:
    """A call that was made when a preview went on, with its ``answer`` or the
    ``error`` that it failed with. ``usage`` has the tokens and the cost, if the step
    recorded them."""

    task: str
    step: str
    answer: Any
    error: str | None
    usage: dict[str, Any] | None
    took_ms: int

    def __str__(self) -> str:
        lines = [f"{self.task} called {self.step}, {self.took_ms} ms"]
        if self.usage is not None:
            spent = f"{self.usage['input_tokens']} tokens in"
            spent += f", {self.usage['output_tokens']} out"
            if self.usage.get("cost") is not None:
                spent += f", cost {self.usage['cost']}"
            lines.append(f"  {spent}")
        if self.error is not None:
            return "\n".join([*lines, f"  failed with {self.error}"])
        return "\n".join([*lines, _indented(self.answer)])


@dataclass(frozen=True)
class Preview:
    """A run that stopped before the calls in ``calls``, which nobody has made.

    ``made`` has the calls that were made since the last stop, and ``report`` how the
    run is, ``paused`` until it ends.
    """

    report: Report
    calls: list[PreviewedCall]
    made: list[MadeCall]
    _flow: Flow = field(repr=False)
    _store: _Store = field(repr=False)
    _shown: _core.ShownCalls = field(repr=False)

    def go_on(self, *calls: PreviewedCall) -> Preview:
        """Makes ``calls``, or all those it shows without any, and stops before the
        next ones. A call that is no longer the same as the one shown is not made, and
        is shown again as it is now."""
        chosen = [self._position(call) for call in calls or self.calls]
        run_id = self.report.run_id
        parts = _core.preview_on(self._flow, run_id, self._shown, chosen, self._store)
        return _preview(self._flow, self._store, parts)

    def finish(self) -> Report:
        """Runs what is left, with every call, and returns how it went."""
        return _report(_core.preview_rest(self._flow, self.report.run_id, self._store))

    def _position(self, call: PreviewedCall) -> int:
        for position, shown in enumerate(self.calls):
            if shown is call:
                return position
        raise ValueError("go_on only makes calls that this preview shows")

    def __str__(self) -> str:
        run = f"run {self.report.run_id} {self.report.state}"
        return "\n\n".join(str(part) for part in [*self.made, *self.calls, run])


def preview(flow: Flow, /, *, store: _Store = None, **params: Any) -> Preview:
    """Runs the flow up to its calls to the outside world and stops before them.

    The code of the tasks runs with its real data, and ``calls`` has what each
    ``ctx.step`` and each judge would send. Print it to read it. ``go_on`` makes those
    calls and stops before the next ones, and ``finish`` runs the rest. The run is an
    ordinary one that stays ``paused``, so no daemon goes on with it.

    Limit: what a task does outside its steps does happen, and happens again each time
    that the preview goes on.
    """
    flow._check_params(params)
    text = _json_text(params, "run parameters")
    return _preview(flow, store, _core.preview(flow, text, store))


def _preview(flow: Flow, store: _Store, parts: _core._PreviewParts) -> Preview:
    report, shown, made = parts
    return Preview(
        report=_report(report),
        calls=[PreviewedCall(**call) for call in json.loads(shown.to_json())],
        made=[_made(**call) for call in json.loads(made)],
        _flow=flow,
        _store=store,
        _shown=shown,
    )


def _made(answer: dict[str, Any], **call: Any) -> MadeCall:
    return MadeCall(answer=answer.get("Ok"), error=answer.get("Err"), **call)


def _indented(value: Any) -> str:
    """``value`` for a person, with text as it is and anything else as JSON."""
    if value is None:
        return "  without a request"
    is_text = isinstance(value, str)
    text = value if is_text else json.dumps(value, indent=2, ensure_ascii=False)
    return "\n".join(f"  {line}" for line in text.splitlines())
