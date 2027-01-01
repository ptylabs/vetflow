"""Tests vetflow the way a user gets it, from the wheel instead of the repo.

    python3 scripts/check_installed.py

It builds the wheel, installs it with pip into a new virtual environment on
the oldest supported Python, with the newest dependency versions pip finds,
and runs the Python test suite and the examples from a folder outside the
repo, with that environment's `vetflow` command first on the PATH. A file
missing from the wheel, a broken entry point or a new dependency release that
breaks vetflow fails here even when the tests pass in the repo.
"""

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OLDEST_PYTHON = "3.11"


def run(command: list[str | Path], **kwargs) -> None:
    print(f"$ {' '.join(map(str, command))}", flush=True)
    if subprocess.run(command, **kwargs).returncode != 0:
        sys.exit(1)


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="vetflow-installed-") as tmp:
        tmp = Path(tmp)
        run(["uv", "build", "--wheel", "--out-dir", tmp / "dist"], cwd=ROOT)
        (wheel,) = (tmp / "dist").glob("*.whl")

        venv = tmp / "venv"
        run(["uv", "venv", "--seed", "--python", OLDEST_PYTHON, venv])
        bin_dir = venv / ("Scripts" if os.name == "nt" else "bin")
        python = bin_dir / "python"
        # With both extras, so the judge tests run and the extras are checked.
        with_extras = f"{wheel}[anthropic,openai]"
        tools = [
            "pytest",
            "pytest-xdist",
            "componentize-py>=0.26,<0.27",
            "noiseprotocol",
        ]
        run([python, "-m", "pip", "install", "--quiet", with_extras, *tools])

        work = tmp / "work"
        shutil.copytree(ROOT / "python" / "tests", work / "python" / "tests")
        shutil.copytree(ROOT / "examples", work / "examples")
        # The tests run these pipelines too.
        for pipeline in ["warehouse", "invoices", "trips"]:
            folder = Path("benchmarks") / pipeline
            shutil.copytree(ROOT / folder, work / folder)
        # And the code of this chapter.
        (work / "docs").mkdir()
        for chapter in ["from-airflow.md", "preview.md", "trial.md"]:
            shutil.copy(ROOT / "docs" / chapter, work / "docs" / chapter)
        env = {
            **os.environ,
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "VIRTUAL_ENV": str(venv),
        }
        env.pop("PYTHONPATH", None)
        # By its full path, so another vetflow on the PATH cannot stand in for it.
        run([bin_dir / "vetflow", "--version"], cwd=work, env=env)
        pytest = ["-m", "pytest", "--numprocesses=4", "--dist=loadfile"]
        run(
            [python, *pytest, "-q", "-W", "error", "-p", "no:cacheprovider"],
            cwd=work / "python" / "tests",
            env=env,
        )


if __name__ == "__main__":
    main()
