"""The pipeline in vetflow. Running it serves the flow."""

import os
from functools import partial

import steps

import vetflow as vf

task = partial(vf.task, retries=1, retry_delay=1)


@vf.wait_until(every=5, timeout=180, retries=1, retry_delay=1)
def arrived(folder: str, day: str) -> bool:
    return steps.invoices_of(folder, day).is_file()


@task(depends_on=[arrived], run_if="any_failed")
def tell_operations(folder: str, day: str) -> None:
    steps.tell(folder, "operations", f"no invoices on {day}")


@task(depends_on=[arrived])
def transform(folder: str, day: str) -> str:
    return steps.transform(folder, day)


@task
def load(folder: str, day: str, transform: str) -> int:
    return steps.load(folder, day, transform)


@task
def tell_analysts(folder: str, day: str, load: int) -> None:
    steps.tell(folder, "analysts", f"{load} on {day}")


@task(depends_on=[load, vf.when(steps.is_monday)])
def weekly_report(folder: str, day: str) -> int:
    return steps.weekly_report(folder, day)


work = [transform, load, tell_analysts, weekly_report]
flow = vf.Flow("invoices", [arrived, tell_operations, *work])

if __name__ == "__main__":
    vf.serve([flow], store=os.environ["STORE"])
