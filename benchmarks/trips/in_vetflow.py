"""The pipeline in vetflow. Running it serves both flows."""

import os
from functools import partial

import steps

import vetflow as vf

task = partial(vf.task, retries=1, retry_delay=1)
shell = partial(vf.shell, retries=1, retry_delay=1)


@task
def month(interval_start: str) -> str:
    return interval_start[:7]


download = shell(
    "download",
    'curl -sSf "$SOURCE/$month.csv.gz" -o "$FOLDER/$month.csv.gz"',
    reads=month,
)


@task(depends_on=[download])
def summarize(month: str) -> dict[str, int]:
    return steps.summarize(month)


@task
def load(month: str, summarize: dict[str, int]) -> None:
    steps.load(month, summarize)


purge = shell("purge", 'rm -f "$FOLDER/$month.csv.gz"', reads=month, depends_on=load)


@task
def rank() -> None:
    steps.rank()


trips = vf.Flow("trips", [month, download, summarize, load, purge])
ranking = vf.Flow("ranking", [rank])
ranking.schedule(after=vf.after(trips))

if __name__ == "__main__":
    vf.serve([trips, ranking], store=os.environ["STORE"])
