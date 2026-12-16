"""Where the secrets of a task come from. Only the source and the version are
part of the cache key, never the value.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class SecretRef:
    """A secret source. ``kind`` is ``env`` or ``file``."""

    kind: str
    location: str
    version: str | None = None


def env(name: str, *, version: str | None = None) -> SecretRef:
    """An environment variable of the process running the task. Changing
    ``version`` makes the task's cached outputs stale.
    """
    return SecretRef("env", name, version)


def file(path: str | os.PathLike[str], *, version: str | None = None) -> SecretRef:
    """A file holding only the secret, with ``~`` standing for the home
    folder. A trailing newline is ignored."""
    return SecretRef("file", os.path.expanduser(os.fspath(path)), version)
