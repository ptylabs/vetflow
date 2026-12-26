"""Runners for tasks whose work is done by a program or by a WebAssembly
component instead of by their Python function."""

from __future__ import annotations

import hashlib
import json
import os
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Allow:
    """What a program may reach. Made with ``vf.allow``."""

    __module__ = "vetflow"

    read: tuple[str, ...]
    write: tuple[str, ...]
    hosts: tuple[str, ...]
    network: bool


def allow(
    *,
    read: Iterable[str | os.PathLike[str]] = (),
    write: Iterable[str | os.PathLike[str]] = (),
    hosts: Iterable[str] = (),
    network: bool = False,
) -> Allow:
    """The files and the network that a program of ``vf.process`` or a component
    of ``vf.wasm`` may use, and it reaches nothing else.

    ``read`` and ``write`` are paths, and a folder counts with everything in it.
    ``hosts`` are the ones it may talk to over https, with their port, as in
    ``"api.example.com:443"``. ``network`` lets it connect anywhere.
    """
    for option, given in (("read", read), ("write", write), ("hosts", hosts)):
        if isinstance(given, str | os.PathLike):
            raise TypeError(f"{option} takes a list, such as [{str(given)!r}]")
    return Allow(
        tuple(os.fspath(path) for path in read),
        tuple(os.fspath(path) for path in write),
        tuple(hosts),
        network,
    )


@dataclass(frozen=True)
class Process:
    """Another program that does the work of a task. Made with ``vf.process``."""

    __module__ = "vetflow"

    program: tuple[str, ...]
    env: dict[str, str]
    folder: str | None
    limits: Allow | None
    channel: bool

    def _key(self) -> str:
        """Goes into the version of the task, so another command runs again."""
        limits = vars(self.limits) if self.limits else None
        parts: list[object] = [
            self.program,
            self.env,
            self.folder,
            limits,
            self.channel,
        ]
        return _hash(parts)

    # What the Rust side reads.

    @property
    def kind(self) -> str:
        return "process"

    @property
    def command(self) -> list[str]:
        """The program, behind ``vetflow shim`` unless it talks to vetflow itself."""
        if self.channel:
            return list(self.program)
        return [sys.executable, "-m", "vetflow", "shim", "--", *self.program]

    @property
    def allow(self) -> Allow | None:
        """The limits with what the shim needs to start."""
        if self.limits is None or self.channel:
            return self.limits
        limits = self.limits
        read = (*interpreter_folders(), *limits.read)
        return Allow(read, limits.write, limits.hosts, limits.network)

    @property
    def max_memory(self) -> None:
        return None


@dataclass(frozen=True)
class Wasm:
    """A WebAssembly component that does the work of a task. Made with
    ``vf.wasm``."""

    __module__ = "vetflow"

    command: tuple[str, ...]
    env: dict[str, str]
    allow: Allow | None
    max_memory: int
    # The hash of the component.
    code: str

    def _key(self) -> str:
        limits = vars(self.allow) if self.allow else None
        # Where the file is does not matter, only what is in it.
        args = self.command[1:]
        return _hash([self.code, args, self.env, limits, self.max_memory])

    @property
    def kind(self) -> str:
        return "wasm"

    @property
    def folder(self) -> None:
        return None


Runner = Process | Wasm


def process(
    program: str | os.PathLike[str],
    *args: str,
    env: Mapping[str, str] | None = None,
    folder: str | os.PathLike[str] | None = None,
    allow: Allow | None = None,
    channel: bool = False,
) -> Process:
    """A program for the ``runner`` of a task, in any language.

    It gets one JSON document on stdin, with ``params``, ``inputs``, ``secrets``
    and the rest of what the attempt has, and what it prints as JSON is the output
    of the task. What it writes to stderr goes to the log of the task, and an exit
    status other than 0 fails the attempt.

    Its environment is empty except for ``env``, so give it a ``PATH`` when it is
    not in ``/bin`` or ``/usr/bin``. It runs in ``folder``, or in a new empty one that
    is deleted afterwards. With ``allow``, made with ``vf.allow``, it can only
    reach what that lists, which needs Linux.

    With ``channel`` the program does not get that document. It speaks the protocol
    of vetflow on file descriptor 3, or on its stdin on Windows, and then it can also
    make steps.
    """
    return Process(
        (os.fspath(program), *args),
        _environment(env),
        None if folder is None else os.fspath(folder),
        _limits(allow),
        channel,
    )


def wasm(
    component: str | os.PathLike[str],
    *args: str,
    env: Mapping[str, str] | None = None,
    allow: Allow | None = None,
    max_memory: int = 512 * 1024 * 1024,
) -> Wasm:
    """A WebAssembly component for the ``runner`` of a task, for code that you do
    not trust.

    ``component`` is the file of a command for WASI 0.2. It gets and gives the same
    JSON as a program of ``vf.process``. It reaches no files and no network
    unless ``allow``, made with ``vf.allow``, says so, on every system. The paths in it
    have to be folders, and it reaches the ``hosts`` with the requests of ``wasi:http``.
    ``max_memory`` is how many bytes it may use.
    """
    if not isinstance(max_memory, int) or max_memory < 1:
        raise ValueError(f"max_memory must be a number of bytes, not {max_memory!r}")
    file = Path(component)
    code = hashlib.sha256(file.read_bytes()).hexdigest()
    return Wasm((str(file), *args), _environment(env), _limits(allow), max_memory, code)


def interpreter_folders() -> tuple[str, ...]:
    """What this Python reads to start and to import vetflow."""
    package = Path(__file__).resolve().parent
    return (sys.prefix, sys.base_prefix, str(package.parent))


def _environment(env: Mapping[str, str] | None) -> dict[str, str]:
    for name, value in (env or {}).items():
        if not isinstance(value, str):
            raise TypeError(
                f"env takes text, not {value!r} for {name}, and secrets go in the"
                " secrets of the task"
            )
    return dict(env or {})


def _limits(allow: Allow | None) -> Allow | None:
    if allow is not None and not isinstance(allow, Allow):
        raise TypeError(f"allow takes vf.allow(...), not {allow!r}")
    return allow


def _hash(parts: list[object]) -> str:
    text = json.dumps(parts, sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()[:16]
