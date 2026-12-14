"""A small ETL flow: extract, two parallel transforms, then load.

    uv run python examples/etl.py [store.db]

Without a store it uses the default one, which ``vetflow runs`` reads. Run it
twice: the cached ``extract`` is not executed the second time. Then
look at the run with ``vetflow runs`` and ``vetflow show``.
"""

import sys
import time
from dataclasses import dataclass

import vetflow as vf


@dataclass
class Reading:
    sensor: str
    value: float


@vf.task(cache=True)
def extract(source: str) -> list[Reading]:
    print(f"extracting from {source}")
    time.sleep(0.3)  # a slow download, worth caching
    return [Reading("a", 4), Reading("b", 15), Reading("a", 23), Reading("b", 42)]


@vf.task
def total(extract: list[Reading]) -> float:
    return sum(r.value for r in extract)


@vf.task(retries=2)
def peak(extract: list[Reading]) -> Reading:
    return max(extract, key=lambda r: r.value)


@vf.task
def load(total: float, peak: Reading) -> str:
    return f"total {total}, peak {peak.value} on sensor {peak.sensor}"


flow = vf.Flow("etl", [extract, total, peak, load], max_parallel=2)

if __name__ == "__main__":
    store = sys.argv[1] if len(sys.argv) > 1 else None
    report = vf.run(flow, store=store, source="sensors.csv")
    print(report.run_id, report.state)
    print(report.outputs["load"])
