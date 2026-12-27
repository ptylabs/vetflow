import asyncio
import os

from dbos import DBOS
from shapes import AT_ONCE, measure

DBOS(
    config={
        "name": "benchmark",
        "system_database_url": os.environ["STORE"],
        "log_level": "ERROR",
        "run_admin_server": False,
    }
)


@DBOS.step()
def step() -> int:
    return 1


@DBOS.step()
async def async_step() -> int:
    return 1


@DBOS.workflow()
def chain(count: int) -> None:
    for _ in range(count):
        step()


@DBOS.workflow()
async def wide(count: int) -> None:
    free = asyncio.Semaphore(AT_ONCE)

    async def one() -> None:
        async with free:
            await async_step()

    await asyncio.gather(*[one() for _ in range(count)])
    await async_step()


def run(kind: str, count: int) -> None:
    if kind == "wide":
        asyncio.run(wide(count))
    else:
        chain(count)


DBOS.launch()
measure(run)
DBOS.destroy()
