import os

from shapes import AT_ONCE, measure

import vetflow as vf


def flow(kind: str, count: int) -> vf.Flow:
    tasks: list[vf.Task] = []
    for i in range(count):
        after = tasks[-1:] if kind == "chain" else []
        tasks.append(vf.Task(lambda: 1, name=f"t{i}", version="1", depends_on=after))
    if kind == "wide":
        end = vf.Task(lambda: 1, name="end", version="1", depends_on=list(tasks))
        tasks.append(end)
    return vf.Flow(f"{kind}{count}", tasks, max_parallel=AT_ONCE)


def run(kind: str, count: int) -> None:
    vf.run(flow(kind, count), store=os.environ["STORE"]).raise_for_failure()


measure(run)
