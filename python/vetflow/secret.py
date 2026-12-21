"""Where the secrets of a task come from. Only the source and the version are
part of the cache key, never the value.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class SecretRef:
    """A secret source. ``kind`` is ``env``, ``file`` or ``keyring``, and only
    the last one has an ``account``, with the service in ``location``."""

    kind: str
    location: str
    version: str | None = None
    account: str | None = None


def env(name: str, *, version: str | None = None) -> SecretRef:
    """An environment variable of the process running the task. Changing
    ``version`` makes the task's cached outputs stale.
    """
    return SecretRef("env", name, version)


def file(path: str | os.PathLike[str], *, version: str | None = None) -> SecretRef:
    """A file holding only the secret, with ``~`` standing for the home
    folder. A trailing newline is ignored."""
    return SecretRef("file", os.path.expanduser(os.fspath(path)), version)


def keyring(service: str, account: str, *, version: str | None = None) -> SecretRef:
    """An entry of the OS keyring, which is the Keychain on macOS, the
    Credential Manager on Windows and the Secret Service on Linux."""
    return SecretRef("keyring", service, version, account)
