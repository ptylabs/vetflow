"""Pools, which limit how many tasks run at once across runs and processes."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Pool:
    """A resource that tasks share. Made with ``vf.pool``."""

    __module__ = "vetflow"

    name: str
    slots: int


def pool(name: str, *, slots: int) -> Pool:
    """A pool for the ``pool`` of a task, such as an API that takes two calls at
    a time.

    Each attempt of a task takes one of the ``slots`` while it runs, and waits
    for one when none is free. Tasks that name the same pool share it across
    every run, flow and process that uses the store. The number of slots is not
    stored, so give the same one everywhere.
    """
    if not name:
        raise ValueError("a pool needs a name")
    if not isinstance(slots, int) or isinstance(slots, bool) or slots < 1:
        raise ValueError(f"slots must be a whole number of at least 1, not {slots!r}")
    return Pool(name, slots)
