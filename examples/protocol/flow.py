"""Runs a task whose program speaks the protocol of vetflow itself.

    pip install vetflow noiseprotocol
    python examples/protocol/flow.py

The first attempt fails after its call to the model. The second one gets the answer
that vetflow kept, so the model is asked once.
"""

import sys
from pathlib import Path

import vetflow as vf

CLIENT = Path(__file__).parent / "client.py"


@vf.task
def text() -> str:
    return "a long article"


@vf.task(
    runner=vf.process(sys.executable, str(CLIENT), channel=True),
    retries=1,
    retry_delay=0.1,
)
def summary(text: str, fail_once: bool) -> str: ...


flow = vf.Flow("protocol", [text, summary])

if __name__ == "__main__":
    report = vf.run(flow, fail_once=True)
    report.raise_for_failure()
    print(report.outputs["summary"])
