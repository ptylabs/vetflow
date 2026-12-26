"""The ``vetflow`` command, the same one as the Rust binary, run from the extension."""

import os
import signal
import sys

from vetflow import _core
from vetflow._runner import interpreter_folders


def main() -> None:
    # Python turns Ctrl-C into an exception it can only raise once the Rust
    # code returns, and `vetflow supervise` never returns. The default action
    # ends the process at once, as it does for the Rust binary.
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    # `vetflow service install` writes how to start this same command, and
    # from here that is this interpreter with `-m vetflow`.
    os.environ["VETFLOW_PYTHON"] = sys.executable
    # What it reads to start, for the commands of `vetflow serve` that may
    # only read what their manifest lists.
    os.environ["VETFLOW_PYTHON_FOLDERS"] = os.pathsep.join(interpreter_folders())
    sys.exit(_core.cli(["vetflow", *sys.argv[1:]]))
