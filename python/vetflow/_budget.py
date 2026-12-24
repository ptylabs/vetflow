"""Limits on what a task or a run may use. The engine in Rust counts and stops."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Budget:
    """What a task or a run may use. Made with ``vf.budget``."""

    __module__ = "vetflow"

    tokens: int | None
    cost: float | None
    seconds: float | None
    steps: int | None


def budget(
    *,
    tokens: int | None = None,
    cost: float | None = None,
    seconds: float | None = None,
    steps: int | None = None,
) -> Budget:
    """Limits for the ``budget`` of a task or of a flow.

    ``tokens`` counts the input and output tokens that steps and judges record,
    and ``cost`` what they cost, in the currency they record it in. ``steps``
    counts the calls made with ``ctx.step`` and those of judges, without the ones
    answered from an earlier attempt. ``seconds`` counts the time with an attempt
    running.

    Once a limit is reached no other call starts, and ``ctx.step`` raises
    ``vf.BudgetExceeded``. A call says what it used after it was made, so the
    last one can go past the budget.
    """
    for name, limit in (("tokens", tokens), ("steps", steps)):
        whole = isinstance(limit, int) and not isinstance(limit, bool)
        if limit is not None and (not whole or limit < 1):
            raise ValueError(
                f"{name} must be a whole number of at least 1, not {limit!r}"
            )
    for name, amount in (("cost", cost), ("seconds", seconds)):
        if amount is not None and not (amount > 0 and math.isfinite(amount)):
            raise ValueError(f"{name} must be above 0, not {amount!r}")
    if tokens is None and cost is None and seconds is None and steps is None:
        raise ValueError("a budget needs at least one limit")
    return Budget(tokens, cost, seconds, steps)
