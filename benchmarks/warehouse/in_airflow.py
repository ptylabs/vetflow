"""The pipeline in Airflow 3."""

from datetime import datetime, timedelta

import steps
from airflow.sdk import dag, task


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    params={"folder": "", "day": ""},
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=1),
        "execution_timeout": timedelta(minutes=30),
    },
)
def warehouse():
    @task
    def find(source: str, params: dict) -> str:
        return steps.find(params["folder"], source)

    @task
    def load_raw(paths: list[str], params: dict) -> dict[str, int]:
        return steps.load_raw(params["folder"], params["day"], list(paths))

    @task
    def clean(params: dict) -> dict[str, int]:
        return steps.clean(params["folder"], params["day"])

    @task
    def sales(params: dict) -> int:
        return steps.sales_by_city(params["folder"], params["day"])

    @task(trigger_rule="all_done")
    def audit(params: dict, ti) -> str:
        made = ti.xcom_pull(task_ids="sales")
        return steps.audit(params["folder"], params["day"], made)

    found = [find.override(task_id=f"find_{name}")(name) for name in steps.SOURCES]
    load_raw(found) >> clean() >> sales() >> audit()


warehouse()
