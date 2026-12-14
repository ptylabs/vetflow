"""The ``vetflow`` command installed with the package.

It is the same command as the Rust binary of the ``vetflow-cli`` crate, run
from the compiled extension, so installing the Python package is enough.
"""

import os
import signal
import sys

from vetflow import _core


def main() -> None:
    # Python turns Ctrl-C into an exception it can only raise once the Rust
    # code returns, and `vetflow supervise` never returns. The default action
    # ends the process at once, as it does for the Rust binary.
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    # `vetflow service install` writes how to start this same command, and
    # from here that is this interpreter with `-m vetflow`.
    os.environ["VETFLOW_PYTHON"] = sys.executable
    sys.exit(_core.cli(["vetflow", *sys.argv[1:]]))
