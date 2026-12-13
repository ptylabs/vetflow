"""The ``vetflow`` command installed with the package.

It is the same command as the Rust binary of the ``vetflow-cli`` crate, run
from the compiled extension, so installing the Python package is enough.
"""

import sys

from vetflow import _core


def main() -> None:
    sys.exit(_core.cli(["vetflow", *sys.argv[1:]]))
