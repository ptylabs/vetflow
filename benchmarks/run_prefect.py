from prefect import flow, task
from prefect.task_runners import ThreadPoolTaskRunner
from shapes import AT_ONCE, measure


@task
def one(before: object = None) -> int:
    return 1


@flow
def chain(count: int) -> None:
    last = None
    for _ in range(count):
        last = one(last)


@flow(task_runner=ThreadPoolTaskRunner(max_workers=AT_ONCE))
def wide(count: int) -> None:
    started = [one.submit() for _ in range(count)]
    one.submit(wait_for=started).result()


def run(kind: str, count: int) -> None:
    (wide if kind == "wide" else chain)(count)


measure(run)
