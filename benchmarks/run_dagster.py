from dagster import (
    DagsterInstance,
    In,
    JobDefinition,
    Nothing,
    in_process_executor,
    job,
    op,
)
from shapes import SHAPES, measure


@op
def first() -> int:
    return 1


@op(ins={"before": In(Nothing)})
def after() -> int:
    return 1


def build(kind: str, count: int) -> JobDefinition:
    @job(name=f"{kind}{count}", executor_def=in_process_executor)
    def tasks():
        if kind == "wide":
            after.alias("end")([first.alias(f"t{i}")() for i in range(count)])
        else:
            last = first()
            for i in range(1, count):
                last = after.alias(f"t{i}")(last)

    return tasks


# As quiet as the others, since each line of its log takes time.
QUIET = {"loggers": {"console": {"config": {"log_level": "ERROR"}}}}
JOBS = {shape: build(*shape) for shape in SHAPES}

with DagsterInstance.get() as instance:

    def run(kind: str, count: int) -> None:
        chosen = JOBS[kind, count]
        assert chosen.execute_in_process(run_config=QUIET, instance=instance).success

    measure(run)
