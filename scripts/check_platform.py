"""Checks on macOS and Windows what the tests only cover on Linux.

    python3 scripts/check_platform.py

It installs the wheel in a new virtual environment and checks that the master
key and a task's secret live in the keyring of the system, and that Ctrl-C
stops a run. The Platforms workflow runs it. It writes to the keyring, and on
macOS it changes the default keychain, so it refuses to run outside CI.
"""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WINDOWS = sys.platform == "win32"
SECRET = "kr-7f3a9c"

FLOW = f"""
import os, signal, sys, time
import vetflow as vf

@vf.task(secrets={{"api_key": vf.secret.keyring("weather", "api_key")}})
def ask(api_key: vf.Secret) -> bool:
    return api_key.expose() == "{SECRET}"

@vf.task
def stall() -> None:
    if sys.platform == "win32":
        os.kill(0, signal.CTRL_C_EVENT)
    else:
        os.kill(os.getpid(), signal.SIGINT)
    time.sleep(60)

task = {{"ask": ask, "stall": stall}}[sys.argv[2]]
print(vf.run(vf.Flow("check", [task]), store=sys.argv[1]).outputs)
"""


def run(*command: str | Path, **options) -> str:
    """What the command printed, whatever its exit status."""
    print(f"$ {' '.join(map(str, command))}", flush=True)
    done = subprocess.run(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
        **options,
    )
    print(done.stdout, flush=True)
    return done.stdout


def check(what: str, holds: bool) -> None:
    if not holds:
        sys.exit(f"check_platform.py: {what}")


def save_secret(python: Path) -> None:
    if WINDOWS:
        run("cmdkey", "/generic:api_key.weather", "/user:api_key", f"/pass:{SECRET}")
        return
    # A keychain of its own, since nobody knows the password of the runner's.
    chain = Path.home() / "Library/Keychains/vetflow-check.keychain-db"
    entry = ["-s", "weather", "-a", "api_key"]
    run("security", "create-keychain", "-p", "pw", chain)
    run("security", "set-keychain-settings", chain)
    run("security", "unlock-keychain", "-p", "pw", chain)
    run("security", "list-keychains", "-s", chain)
    run("security", "default-keychain", "-s", chain)
    run("security", "add-generic-password", "-A", *entry, "-w", SECRET, chain)
    # The same as answering "Always Allow" when macOS asks whether this Python
    # may read an entry another program made. It knows Python by its signature.
    signature = run("codesign", "-dvv", python.resolve())
    team = signature.split("TeamIdentifier=")[1].split()[0]
    allowed = f"apple-tool:,apple:,teamid:{team}"
    grant = ["set-generic-password-partition-list", "-S", allowed, "-k", "pw"]
    run("security", *grant, *entry, chain)


def main() -> None:
    if "CI" not in os.environ or sys.platform == "linux":
        sys.exit("check_platform.py: only for macOS and Windows runners in CI")
    os.environ.pop("VETFLOW_KEYRING", None)
    # Windows writes in its old code page otherwise, which lacks what uv prints.
    sys.stdout.reconfigure(encoding="utf-8")
    with tempfile.TemporaryDirectory(prefix="vetflow-platform-") as tmp:
        tmp = Path(tmp)
        run("uv", "build", "--wheel", "--out-dir", tmp / "dist", cwd=ROOT)
        (wheel,) = (tmp / "dist").glob("*.whl")
        run("uv", "venv", "--python", "3.13", tmp / "venv")
        python = tmp / "venv" / ("Scripts/python.exe" if WINDOWS else "bin/python")
        run("uv", "pip", "install", "--python", python, wheel)
        save_secret(python)

        script, store = tmp / "flow.py", tmp / "runs.db"
        script.write_text(FLOW)
        # The second process has to find the master key the first one saved.
        for _ in range(2):
            answer = run(python, script, store, "ask", timeout=60)
            check("the secret did not come from the keyring", "'ask': True" in answer)
        check("the master key is in a file", not list(tmp.glob("*.key")))

        # Windows sends Ctrl-C to a whole console, so the flow gets its own.
        console = {"creationflags": 0x10} if WINDOWS else {}
        stopped = run(python, script, store, "stall", timeout=60, **console)
        check("Ctrl-C did not stop the run", "KeyboardInterrupt" in stopped)
    print("the keyring and Ctrl-C work here")


if __name__ == "__main__":
    main()
