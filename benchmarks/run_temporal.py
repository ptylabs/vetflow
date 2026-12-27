import asyncio
import os
import sys
import uuid
from datetime import timedelta

from shapes import AT_ONCE, measure
from temporalio import activity, workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import UnsandboxedWorkflowRunner, Worker


@activity.defn
async def one() -> int:
    return 1


async def call() -> None:
    await workflow.execute_activity(one, start_to_close_timeout=timedelta(seconds=30))


@workflow.defn
class Chain:
    @workflow.run
    async def run(self, count: int) -> None:
        for _ in range(count):
            await call()


@workflow.defn
class Wide:
    @workflow.run
    async def run(self, count: int) -> None:
        await asyncio.gather(*[call() for _ in range(count)])
        await call()


async def start() -> tuple[WorkflowEnvironment, Worker]:
    server = await WorkflowEnvironment.start_local(
        dev_server_extra_args=["--db-filename", os.environ["STORE"]],
        dev_server_log_level="error",
        # So that its size counts too.
        download_dest_dir=sys.prefix,
    )
    worker = Worker(
        server.client,
        task_queue="benchmark",
        workflows=[Chain, Wide],
        activities=[one],
        max_concurrent_activities=AT_ONCE,
        workflow_runner=UnsandboxedWorkflowRunner(),
    )
    await worker.__aenter__()
    return server, worker


loop = asyncio.new_event_loop()
server, worker = loop.run_until_complete(start())


def run(kind: str, count: int) -> None:
    flow = Wide if kind == "wide" else Chain
    name = uuid.uuid4().hex
    start = server.client.execute_workflow
    loop.run_until_complete(start(flow.run, count, id=name, task_queue="benchmark"))


measure(run)
loop.run_until_complete(worker.__aexit__(None, None, None))
loop.run_until_complete(server.shutdown())
