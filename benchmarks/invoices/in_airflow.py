"""The pipeline in Airflow 3."""

from datetime import datetime, timedelta

import steps
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, task


@dag(
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=100,
    params={"folder": "", "day": ""},
    default_args={"retries": 1, "retry_delay": timedelta(seconds=1)},
)
def invoices():
    arrived = FileSensor(
        task_id="arrived",
        filepath="{{ params.folder }}/{{ params.day }}.csv",
        poke_interval=5,
        timeout=180,
        deferrable=True,
    )

    @task(trigger_rule="all_failed")
    def tell_operations(params: dict) -> None:
        steps.tell(params["folder"], "operations", f"no invoices on {params['day']}")

    @task
    def transform(params: dict) -> str:
        return steps.transform(params["folder"], params["day"])

    @task
    def load(transformed: str, params: dict) -> int:
        return steps.load(params["folder"], params["day"], transformed)

    @task
    def tell_analysts(loaded: int, params: dict) -> None:
        steps.tell(params["folder"], "analysts", f"{loaded} on {params['day']}")

    @task.short_circuit
    def is_monday(params: dict) -> bool:
        return steps.is_monday(params["day"])

    @task
    def weekly_report(params: dict) -> int:
        return steps.weekly_report(params["folder"], params["day"])

    transformed = transform()
    loaded = load(transformed)
    arrived >> [transformed, tell_operations()]
    tell_analysts(loaded)
    loaded >> is_monday() >> weekly_report()


invoices()
