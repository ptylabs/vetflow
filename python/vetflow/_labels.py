"""Policies on where labelled data may go. The labels are options of
``vf.task``, and the engine in Rust works out how far they reach.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class Policy:
    """Where data with a label may not go. Made with ``vf.deny``."""

    __module__ = "vetflow"

    label: str
    to: tuple[str, ...] | None


def deny(label: str, *, to: str | Iterable[str] | None = None) -> Policy:
    """A policy for ``vf.Flow`` that keeps data labelled ``label`` from being
    sent to ``to``, one or more of the names tasks give in ``sends_to``, or
    anywhere when not given.
    """
    return Policy(label, None if to is None else tuple(names(to)))


def names(value: str | Iterable[str]) -> list[str]:
    """One name or several, as a list."""
    return [value] if isinstance(value, str) else list(value)
