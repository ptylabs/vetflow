"""Where the secrets of a task come from.

A task declares its secrets with ``@vf.task(secrets={...})`` and receives each
one as a ``vf.Secret`` in the parameter of the same name. The engine reads the
value when an attempt starts and removes it from the task's errors and
outputs before they are stored. Only the source and the version below take
part in the cache key, never the value.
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
    """An environment variable of the process running the task.

    Changing ``version`` makes cached outputs of the task stale, so rotating a
    key and bumping the version runs the task again.
    """
    return SecretRef("env", name, version)


def file(path: str | os.PathLike[str], *, version: str | None = None) -> SecretRef:
    """A file holding only the secret, with ``~`` standing for the home
    folder. A trailing newline is ignored."""
    return SecretRef("file", os.path.expanduser(os.fspath(path)), version)
