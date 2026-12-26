"""Pools, which limit how many tasks run at once, or how often they start, across
runs and processes."""

from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class Pool:
    """A resource that tasks share. Made with ``vf.pool``."""

    __module__ = "vetflow"

    name: str
    slots: int | None
    starts: int | None
    per: float


def pool(
    name: str, *, slots: int | None = None, starts: int | None = None, per: float = 60
) -> Pool:
    """A pool for the ``pool`` of a task, such as an API that takes two calls at
    a time or fifty a minute.

    Each attempt of a task takes one of the ``slots`` while it runs, and waits
    for one when none is free. With ``starts`` no more than that many attempts
    start in any ``per`` seconds, a minute unless set. Tasks that name the same
    pool share it across every run, flow and process that uses the store. The
    limits are not stored, so give the same ones everywhere.
    """
    if not name:
        raise ValueError("a pool needs a name")
    for option, limit in (("slots", slots), ("starts", starts)):
        whole = isinstance(limit, int) and not isinstance(limit, bool)
        if limit is not None and (not whole or limit < 1):
            raise ValueError(
                f"{option} must be a whole number of at least 1, not {limit!r}"
            )
    if slots is None and starts is None:
        raise ValueError("a pool needs slots or starts")
    if not (per > 0 and math.isfinite(per)):
        raise ValueError(f"per must be above 0, not {per!r}")
    return Pool(name, slots, starts, per)


class RetryAfter(Exception):
    """Raised by a task to be tried again in ``seconds``, such as what a service
    asks for in ``Retry-After``. The task needs ``retries``, and this wait takes the
    place of its ``retry_delay`` once.
    """

    __module__ = "vetflow"

    def __init__(self, seconds: float, message: str = "") -> None:
        if not (seconds >= 0 and math.isfinite(seconds)):
            raise ValueError(f"seconds must be 0 or more, not {seconds!r}")
        super().__init__(message or f"asked to wait {seconds:g} seconds")
        self.seconds = seconds
