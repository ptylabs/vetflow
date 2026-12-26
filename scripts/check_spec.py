"""Checks the TLA+ models in spec/ with TLC.

    python3 scripts/check_spec.py

`<Model>.cfg` describes the protocol as the code runs it, and TLC must find no
error, as in any other `<Model><Name>.cfg` that checks one part of it on its
own. `<Model>Broken.cfg` turns off one safeguard the code relies on, and TLC
must find an invariant broken, which shows the invariants are strong enough to
notice the bug that safeguard prevents. TLC comes from a pinned release,
checked against its hash and kept in ~/.cache/vetflow, and needs Java 11 or
newer.
"""

import hashlib
import os
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "spec"
TLA_VERSION = "1.7.4"
TLA_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
TLA_URL = (
    f"https://github.com/tlaplus/tlaplus/releases/download/v{TLA_VERSION}/tla2tools.jar"
)
# Threads of TLC. The other checks may run at the same time.
WORKERS = min(4, os.cpu_count() or 1)
# What TLC exits with when it finds an invariant broken.
SAFETY_VIOLATION = 12


def tla_tools() -> Path:
    """The pinned tla2tools.jar, downloaded the first time."""
    jar = Path.home() / ".cache" / "vetflow" / f"tla2tools-{TLA_VERSION}.jar"
    if not jar.exists():
        jar.parent.mkdir(parents=True, exist_ok=True)
        print(f"downloading {TLA_URL}", flush=True)
        partial = jar.with_suffix(".part")
        urllib.request.urlretrieve(TLA_URL, partial)
        partial.rename(jar)
    digest = hashlib.sha256(jar.read_bytes()).hexdigest()
    if digest != TLA_SHA256:
        jar.unlink()
        sys.exit(f"check_spec.py: {jar.name} has hash {digest}, not {TLA_SHA256}")
    return jar


def tlc(jar: Path, model: Path, config: Path) -> int:
    # TLC keeps its states on disk, in a folder that is thrown away after.
    with tempfile.TemporaryDirectory(prefix="vetflow-tlc-") as metadir:
        return _run_tlc(jar, model, config, metadir)


def _run_tlc(jar: Path, model: Path, config: Path, metadir: str) -> int:
    command = [
        "java",
        "-XX:+UseParallelGC",
        "-cp",
        str(jar),
        "tlc2.TLC",
        "-workers",
        str(WORKERS),
        "-deadlock",
        "-metadir",
        metadir,
        "-config",
        config.name,
        model.name,
    ]
    print(f"$ {' '.join(command)}", flush=True)
    return subprocess.run(command, cwd=SPEC).returncode


def main() -> None:
    jar = tla_tools()
    for model in sorted(SPEC.glob("*.tla")):
        broken = model.with_name(f"{model.stem}Broken.cfg")
        for config in sorted(SPEC.glob(f"{model.stem}*.cfg")):
            if config == broken:
                continue
            code = tlc(jar, model, config)
            if code != 0:
                sys.exit(f"check_spec.py: TLC found a problem with {config.name}")
        code = tlc(jar, model, broken)
        if code != SAFETY_VIOLATION:
            sys.exit(
                f"check_spec.py: TLC exited with {code} on {broken.name}, where an"
                " invariant should break"
            )
        print(f"{broken.name}: an invariant breaks, as it should", flush=True)


if __name__ == "__main__":
    main()
