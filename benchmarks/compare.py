"""Measures the same empty flows in vetflow and in others, one after another.

    python3 benchmarks/compare.py [--wheel vetflow.whl] [system ...]

It needs Linux with systemd, uv and Docker, takes about twenty minutes and leaves its
environments in target/benchmarks. The machine should have nothing else to do meanwhile.
The numbers go to benchmarks/results.json, and chart.py draws them.
"""

import argparse
import json
import os
import shutil
import signal
import subprocess
import time
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from resources import group_of

HERE = Path(__file__).resolve().parent
WORK = HERE.parent / "target" / "benchmarks"
STATE = WORK / "state"
RESULTS = HERE / "results.json"
REPEAT = 5

AIRFLOW = "3.4.1"
CONSTRAINTS = (
    "https://raw.githubusercontent.com/apache/airflow/"
    f"constraints-{AIRFLOW}/constraints-3.12.txt"
)
PACKAGES = {
    "vetflow": ["vetflow"],
    "dbos": ["dbos==3.9.0"],
    "prefect": ["prefect==3.9.8"],
    "dagster": ["dagster==1.13.35"],
    "temporal": ["temporalio==1.38.0"],
    "airflow": [
        f"apache-airflow=={AIRFLOW}",
        "psycopg2-binary",
        "asyncpg",
        f"--constraints={CONSTRAINTS}",
    ],
}
DATABASE = "vetflow-benchmarks"
POSTGRES_PORT = 15432
POSTGRES = f"postgresql://postgres@127.0.0.1:{POSTGRES_PORT}"
PREFECT_PORT = 14200
AIRFLOW_PORT = 18080

# What the chart calls each one, its environment and where it keeps its state.
SYSTEMS = {
    "vetflow, SQLite": ("vetflow", str(STATE / "vetflow.db")),
    "vetflow, Postgres": (
        "vetflow",
        f"postgres://postgres@127.0.0.1:{POSTGRES_PORT}/vetflow",
    ),
    "DBOS, SQLite": ("dbos", f"sqlite:///{STATE / 'dbos.db'}"),
    "DBOS, Postgres": ("dbos", f"{POSTGRES}/dbos"),
    "Temporal, development server": ("temporal", str(STATE / "temporal.db")),
    "Prefect, server with SQLite": ("prefect", ""),
    "Dagster, one process": ("dagster", ""),
    "Airflow, Postgres": ("airflow", f"{POSTGRES}/airflow"),
}


def install(name: str, wheel: str | None) -> None:
    home = WORK / name
    packages = [wheel] if wheel and name == "vetflow" else PACKAGES[name]
    if not home.exists():
        subprocess.run(["uv", "venv", "--quiet", "--python", "3.12", home], check=True)
    python = home / "bin" / "python"
    # The version of our own wheel stays the same while the code changes.
    again = ["--reinstall-package", "vetflow"] if name == "vetflow" else []
    install = ["uv", "pip", "install", "--quiet", "--python", python, *again, *packages]
    subprocess.run(install, check=True, cwd=HERE.parent)


def environment(name: str, store: str) -> dict[str, str]:
    address = f"http://127.0.0.1:{AIRFLOW_PORT}"
    return {
        **os.environ,
        "PATH": f"{WORK / name / 'bin'}:{os.environ['PATH']}",
        "REPEAT": str(REPEAT),
        "STORE": store,
        "STATE": str(STATE),
        "DATABASE": DATABASE,
        # So that nothing asks for the password of the desktop keyring.
        "VETFLOW_KEYRING": "off",
        "XDG_DATA_HOME": str(STATE / "data"),
        "DAGSTER_HOME": str(STATE / "dagster"),
        "PREFECT_HOME": str(STATE / "prefect"),
        "PREFECT_API_URL": f"http://127.0.0.1:{PREFECT_PORT}/api",
        "PREFECT_LOGGING_LEVEL": "ERROR",
        "PREFECT_SERVER_ANALYTICS_ENABLED": "false",
        "AIRFLOW_HOME": str(STATE / "airflow"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        # The place that its file sensor looks in, the whole disk.
        "AIRFLOW_CONN_FS_DEFAULT": "fs://",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": POSTGRES.replace("://", "+psycopg2://")
        + "/airflow",
        "AIRFLOW__API__HOST": "127.0.0.1",
        "AIRFLOW__API__PORT": str(AIRFLOW_PORT),
        "AIRFLOW__API__BASE_URL": address,
        "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"{address}/execution/",
        "AIRFLOW__LOGGING__WORKER_LOG_SERVER_PORT": "18793",
        "AIRFLOW__LOGGING__TRIGGER_LOG_SERVER_PORT": "18794",
    }


def apart(command: list[str | Path]) -> list[str | Path]:
    """The same command in a control group of its own, which counts what it uses."""
    return ["systemd-run", "--user", "--scope", "--quiet", *command]


@contextmanager
def postgres() -> Iterator[int]:
    """With its defaults, so it waits for the disk. Gives its process."""
    subprocess.run(
        ["docker", "run", "--detach", "--name", DATABASE]
        + ["--publish", f"127.0.0.1:{POSTGRES_PORT}:5432"]
        + ["--env", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:15-alpine"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    try:
        ask = f"docker exec {DATABASE} psql -q -h 127.0.0.1 -U postgres -c".split()
        while subprocess.run([*ask, "SELECT 1"], capture_output=True).returncode != 0:
            time.sleep(0.5)
        for database in ["vetflow", "dbos", "airflow"]:
            subprocess.run([*ask, f"CREATE DATABASE {database}"], check=True)
        inspect = ["docker", "inspect", "--format", "{{.State.Pid}}", DATABASE]
        yield int(subprocess.check_output(inspect))
    finally:
        remove = ["docker", "rm", "--force", "--volumes", DATABASE]
        subprocess.run(remove, check=True, stdout=subprocess.DEVNULL)


@contextmanager
def server(name: str, env: dict[str, str]) -> Iterator[int | None]:
    """The server of those that need one, as their guides say to start it. Gives its
    process."""
    if name == "prefect":
        command = ["prefect", "server", "start", "--port", str(PREFECT_PORT)]
        ready = f"http://127.0.0.1:{PREFECT_PORT}/api/health"
    elif name == "airflow":
        dags = STATE / "airflow" / "dags"
        dags.mkdir(parents=True)
        shutil.copy(HERE / "dags.py", dags)
        command = ["airflow", "standalone"]
        ready = f"http://127.0.0.1:{AIRFLOW_PORT}/api/v2/monitor/health"
    else:
        yield None
        return
    with (STATE / f"{name}.log").open("w") as log:
        process = subprocess.Popen(
            apart([WORK / name / "bin" / command[0], *command[1:]]),
            env=env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
        try:
            while not answers(ready):
                time.sleep(1)
            time.sleep(20)  # Airflow still has to find its flows.
            yield process.pid
        finally:
            for how in [signal.SIGTERM, signal.SIGKILL]:
                try:
                    os.killpg(process.pid, how)
                except ProcessLookupError:
                    break
                time.sleep(5)
            process.wait()


def answers(address: str) -> bool:
    try:
        with urllib.request.urlopen(address, timeout=2) as answer:
            return bool(answer.status == 200)
    except OSError:
        return False


def measured(name: str, store: str) -> dict[str, dict]:
    env = environment(name, store)
    runner: list[str | Path] = [WORK / name / "bin" / "python", HERE / f"run_{name}.py"]
    with postgres() as database, server(name, env) as serving:
        used = [serving] if serving else []
        if store.startswith("postgres"):
            used.append(database)
        env["GROUPS_USED"] = ":".join(str(group_of(process)) for process in used)
        done = subprocess.run(
            apart(runner), env=env, stdout=subprocess.PIPE, text=True, check=True
        )
    line = next(line for line in done.stdout.splitlines() if line.startswith("RESULT "))
    result: dict[str, dict] = json.loads(line.removeprefix("RESULT "))
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Measures empty flows.")
    parser.add_argument("--wheel", help="a vetflow that is not on PyPI")
    parser.add_argument("systems", nargs="*", help=f"some of {', '.join(PACKAGES)}")
    asked = parser.parse_args()
    chosen = {
        label: system
        for label, system in SYSTEMS.items()
        if not asked.systems or system[0] in asked.systems
    }
    shutil.rmtree(STATE, ignore_errors=True)
    (STATE / "dagster").mkdir(parents=True)
    (STATE / "dagster" / "dagster.yaml").touch()
    for name in {name for name, _ in chosen.values()}:
        install(name, asked.wheel)
    results = {}
    if asked.systems and RESULTS.exists():
        results = json.loads(RESULTS.read_text())
    for label, (name, store) in chosen.items():
        results[label] = measured(name, store)
        print(label, results[label], flush=True)
        RESULTS.write_text(json.dumps(results, indent=1) + "\n")


if __name__ == "__main__":
    main()
