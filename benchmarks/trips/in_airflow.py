"""The pipeline in Airflow 3."""

from datetime import datetime, timedelta

import steps
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag, task

MONTH = "{{ logical_date.strftime('%Y-%m') }}"
months = Asset("months")
options = {
    "catchup": False,
    "is_paused_upon_creation": False,
    "default_args": {"retries": 1, "retry_delay": timedelta(seconds=1)},
}


@dag(
    schedule="@monthly",
    start_date=datetime(2022, 1, 1),
    end_date=datetime(2025, 12, 31),
    **options,
)
def trips():
    download = BashOperator(
        task_id="download",
        bash_command=f'curl -sSf "$SOURCE/{MONTH}.csv.gz" -o "$FOLDER/{MONTH}.csv.gz"',
    )

    @task
    def summarize(logical_date: datetime) -> dict[str, int]:
        return steps.summarize(f"{logical_date:%Y-%m}")

    @task(outlets=[months])
    def load(cents: dict[str, int], logical_date: datetime) -> None:
        steps.load(f"{logical_date:%Y-%m}", cents)

    purge = BashOperator(
        task_id="purge", bash_command=f'rm -f "$FOLDER/{MONTH}.csv.gz"'
    )

    summary = summarize()
    download >> summary
    load(summary) >> purge


@dag(schedule=[months], max_active_runs=1, **options)
def ranking():
    task(steps.rank)()


trips()
ranking()
