"""What a system uses, read from the control groups of Linux, so all of its processes
count, with its server and its database."""

import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

REST = 10


def group_of(process: int) -> Path:
    path = Path(f"/proc/{process}/cgroup").read_text().strip().removeprefix("0::/")
    return Path("/sys/fs/cgroup") / path


def groups() -> list[Path]:
    """The one of this process, and those of its server and its database."""
    others = os.environ["GROUPS_USED"].split(":")
    return [group_of(os.getpid()), *(Path(path) for path in others if path)]


def field(group: Path, file: str, name: str) -> int:
    for line in (group / file).read_text().splitlines():
        if line.startswith(f"{name} "):
            return int(line.split()[1])
    raise KeyError(name)


def memory() -> float:
    """In MB, without the files that the kernel keeps in memory while there is room."""
    used = sum(
        field(group, "memory.stat", "anon") + field(group, "memory.stat", "shmem")
        for group in groups()
    )
    return used / 1e6


def cpu() -> float:
    return sum(field(group, "cpu.stat", "usage_usec") for group in groups()) / 1e6


def processes() -> int:
    return sum(len((group / "cgroup.procs").read_text().split()) for group in groups())


def disk() -> int:
    """The bytes of the files in the folder of the state and of the databases."""
    folder = Path(os.environ["STATE"])
    files = sum(file.lstat().st_blocks * 512 for file in folder.rglob("*"))
    sql = "SELECT sum(pg_database_size(datname)) FROM pg_database"
    ask = ["docker", "exec", os.environ["DATABASE"], "psql", "-U", "postgres", "-Atc"]
    answer = subprocess.run([*ask, sql], check=True, capture_output=True, text=True)
    return files + int(answer.stdout)


@contextmanager
def highest_memory() -> Iterator[list[float]]:
    seen = [memory()]
    done = threading.Event()

    def look() -> None:
        while not done.wait(0.05):
            seen[0] = max(seen[0], memory())

    thread = threading.Thread(target=look)
    thread.start()
    try:
        yield seen
    finally:
        done.set()
        thread.join()


def measure(run: Callable[[], object], times: int) -> dict[str, float]:
    """At rest, and then with the runs one after another."""
    time.sleep(REST)
    stored, used = disk(), cpu()
    time.sleep(REST)
    resting = cpu() - used
    result = {
        "processes at rest": processes(),
        "memory at rest, MB": memory(),
        "CPU at rest, % of a core": 100 * resting / REST,
    }
    used = cpu()
    with highest_memory() as highest:
        for _ in range(times):
            run()
    # Some of them still write down what happened.
    time.sleep(REST)
    result["highest memory, MB"] = highest[0]
    result["CPU of a run, s"] = (cpu() - used) / times
    result["disk of a run, KB"] = (disk() - stored) / times / 1000
    return result


def installed() -> dict[str, float]:
    """What `pip install` leaves in this environment, without Python itself."""
    folder = Path(sys.prefix)
    packages = list(folder.glob("lib/python*/site-packages/*.dist-info"))
    size = sum(file.lstat().st_blocks * 512 for file in folder.rglob("*"))
    return {"packages": len(packages), "installed, MB": size / 1e6}
