"""The pipeline in vetflow. Running it serves the flow."""

import os
from datetime import timedelta
from functools import partial

import steps

import vetflow as vf

task = partial(vf.task, retries=2, retry_delay=1, timeout=timedelta(minutes=30))


@task
def find_orders(folder: str) -> str:
    return steps.find(folder, "orders")


@task
def find_stores(folder: str) -> str:
    return steps.find(folder, "stores")


@task
def find_products(folder: str) -> str:
    return steps.find(folder, "products")


@task
def load_raw(
    folder: str, day: str, find_orders: str, find_stores: str, find_products: str
) -> dict[str, int]:
    return steps.load_raw(folder, day, [find_orders, find_stores, find_products])


@task(depends_on=[load_raw])
def clean(folder: str, day: str) -> dict[str, int]:
    return steps.clean(folder, day)


@task(depends_on=[clean])
def sales(folder: str, day: str) -> int:
    return steps.sales_by_city(folder, day)


@task(run_if="all_done")
def audit(folder: str, day: str, sales: int | None) -> str:
    return steps.audit(folder, day, sales)


found = [find_orders, find_stores, find_products]
flow = vf.Flow("warehouse", [*found, load_raw, clean, sales, audit])

if __name__ == "__main__":
    vf.serve([flow], store=os.environ["STORE"])
