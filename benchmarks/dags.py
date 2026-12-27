"""The flows of Airflow, which reads them from its own folder."""

import datetime

from airflow.sdk import DAG, dag, task

SHAPES = [("chain", 1), ("chain", 20), ("wide", 200)]
AT_ONCE = 16


def build(kind: str, count: int) -> DAG:
    @dag(
        dag_id=f"{kind}{count}",
        schedule=None,
        start_date=datetime.datetime(2026, 1, 1),
        max_active_tasks=AT_ONCE,
        is_paused_upon_creation=False,
    )
    def tasks():
        @task
        def one() -> int:
            return 1

        made = [one.override(task_id=f"t{i}")() for i in range(count)]
        if kind == "wide":
            made >> one.override(task_id="end")()
        else:
            for before, after in zip(made, made[1:], strict=False):
                before >> after

    return tasks()


for shape in SHAPES:
    build(*shape)
