"""Runs the tests of the engine and the command line with their stores in Postgres.

It uses the server that VETFLOW_TEST_POSTGRES names, such as
postgres://postgres@localhost/postgres, or else one that it starts with Docker and
throws away at the end. Without either the check is skipped, except in CI.
"""

import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# The oldest version that the documentation promises.
IMAGE = "postgres:15-alpine"
LOCATION = "VETFLOW_TEST_POSTGRES"
ENGINE = "crates/vetflow-core"
# They take as long as the rest together, so they run next to them.
SLOWEST = ["chaos", "properties"]
FEATURES = "vetflow-core/postgres,vetflow-core/schema"


def output(*command: str) -> str:
    done = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True)
    return done.stdout.strip()


def start_server() -> tuple[str, str]:
    """The id of the container and the location of its server, once it answers."""
    server = output(
        *("docker", "run", "--detach", "--rm", "--publish", "127.0.0.1::5432"),
        # Without a password, since to check one takes a tenth of a second in a debug
        # build, for each of the many connections that the tests make.
        *("--env", "POSTGRES_HOST_AUTH_METHOD=trust"),
        *("--tmpfs", "/var/lib/postgresql/data"),
        *(IMAGE, "-c", "fsync=off", "-c", "max_connections=500"),
    )
    address = output("docker", "port", server, "5432/tcp").splitlines()[0]
    # The server that prepares the database only listens inside the container.
    ready = ["docker", "exec", server, "pg_isready", "--host", "127.0.0.1"]
    for _ in range(120):
        if subprocess.run(ready, stdout=subprocess.DEVNULL).returncode == 0:
            return server, f"postgres://postgres@{address}/postgres"
        time.sleep(0.5)
    sys.exit("check_postgres.py: the server did not start")


def tests_of(package: str, names: list[str]) -> list[str]:
    command = [
        "cargo",
        "test",
        "--locked",
        "--features",
        FEATURES,
        "--package",
        package,
    ]
    for name in names:
        command += ["--test", name]
    return command


def test(location: str) -> int:
    every = sorted(file.stem for file in (ROOT / ENGINE / "tests").glob("*.rs"))
    rest = [name for name in every if name not in SLOWEST]
    at_once = [
        tests_of("vetflow-core", SLOWEST),
        tests_of("vetflow-core", rest),
        tests_of("vetflow-cli", ["postgres"]),
    ]
    # Keys of stores in a server are in the folder of the user.
    with tempfile.TemporaryDirectory(prefix="vetflow-postgres-") as folder:
        env = {**os.environ, LOCATION: location, "XDG_DATA_HOME": folder}
        for command in at_once:
            subprocess.run([*command, "--no-run"], cwd=ROOT, env=env, check=True)
        print(f"$ {' & '.join(' '.join(command) for command in at_once)}", flush=True)
        running = [subprocess.Popen(command, cwd=ROOT, env=env) for command in at_once]
        return max(abs(process.wait()) for process in running)


def main() -> None:
    if location := os.environ.get(LOCATION):
        sys.exit(test(location))
    if shutil.which("docker") is None:
        if os.environ.get("CI"):
            sys.exit("check_postgres.py: docker is not installed")
        print(f"skipped, since there is no docker and {LOCATION} is not set")
        return
    server, location = start_server()
    try:
        code = test(location)
    finally:
        output("docker", "rm", "--force", server)
    sys.exit(code)


if __name__ == "__main__":
    main()
