"""The flows that every system runs, and how each one is measured."""

import json
import os
import time
from collections.abc import Callable

import resources

# Name, whether the tasks go one after another, and how many there are. The parallel
# one has a last task that waits for all the others.
SHAPES = [("chain", 1), ("chain", 20), ("wide", 200)]
# Tasks that may run at the same time, in every system.
AT_ONCE = 16


def measure(run: Callable[[str, int], float | None]) -> None:
    """Prints the seconds of each run, as `run` says or else as they take here, and what
    the system uses for the widest flow."""
    times = int(os.environ["REPEAT"])
    seconds: dict[str, list[float]] = {}
    for kind, tasks in SHAPES:
        run(kind, tasks)  # The first one of each makes tables and fills caches.
        for _ in range(times):
            # What a system still does after a run is not charged to the next one.
            time.sleep(1)
            start = time.perf_counter()
            told = run(kind, tasks)
            took = time.perf_counter() - start
            seconds.setdefault(f"{kind} {tasks}", []).append(told or took)
    kind, tasks = SHAPES[-1]
    used = resources.installed() | resources.measure(lambda: run(kind, tasks), times)
    print("RESULT", json.dumps({"seconds": seconds, "used": used}))
