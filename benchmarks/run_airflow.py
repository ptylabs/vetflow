"""Starts runs in an Airflow that is already up. Its database says how long each one
took, from when it was asked for until it ended, so its slow command does not count,
and neither does what it uses since it runs in a control group of its own."""

import os
import subprocess
import time
import uuid

import psycopg2
from shapes import measure

database = psycopg2.connect(os.environ["STORE"])
database.autocommit = True


def run(kind: str, count: int) -> float:
    name = uuid.uuid4().hex
    apart = ["systemd-run", "--user", "--scope", "--quiet"]
    subprocess.run(
        [*apart, "airflow", "dags", "trigger", f"{kind}{count}", "--run-id", name],
        check=True,
        capture_output=True,
    )
    while True:
        with database.cursor() as cursor:
            cursor.execute(
                "SELECT state, extract(epoch FROM end_date - queued_at)::float"
                " FROM dag_run WHERE run_id = %s",
                [name],
            )
            state, seconds = cursor.fetchone()
        if state == "failed":
            raise SystemExit("the run failed, see airflow.log")
        if state == "success":
            return seconds
        time.sleep(0.2)


measure(run)
