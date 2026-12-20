"""vf.judge against the real providers, run by the nightly live job. Skipped
unless ``VETFLOW_LIVE`` is set, and each provider is skipped without its key.
The Anthropic model can be changed with ``VETFLOW_LIVE_ANTHROPIC_MODEL``, and
the OpenAI one has to be named in ``VETFLOW_LIVE_OPENAI_MODEL``. With
``VETFLOW_LIVE_OPENAI_BASE_URL`` that model runs on any OpenAI-compatible
server instead, such as a local Ollama, with ``OPENAI_API_KEY`` only if it
asks for one.
"""

import os
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

import vetflow as vf

pytestmark = pytest.mark.skipif(
    not os.environ.get("VETFLOW_LIVE"), reason="set VETFLOW_LIVE to call providers"
)


def models() -> list[vf.JudgeModel]:
    found = []
    if os.environ.get("ANTHROPIC_API_KEY"):
        # The workflow passes an empty value when the variable is not set.
        name = os.environ.get("VETFLOW_LIVE_ANTHROPIC_MODEL") or "claude-haiku-5-5"
        found.append(vf.anthropic(name))
    openai_model = os.environ.get("VETFLOW_LIVE_OPENAI_MODEL")
    base_url = os.environ.get("VETFLOW_LIVE_OPENAI_BASE_URL")
    has_key = bool(os.environ.get("OPENAI_API_KEY"))
    if openai_model and (base_url or has_key):
        key = vf.secret.env("OPENAI_API_KEY") if has_key else None
        found.append(vf.openai(openai_model, base_url=base_url, api_key=key))
    return found


@pytest.mark.parametrize("model", models() or [None], ids=lambda m: m and m.provider)
def test_a_real_judge_passes_a_faithful_summary_and_rejects_a_wrong_one(
    model: vf.JudgeModel | None, tmp_path: Path
) -> None:
    if model is None:
        pytest.skip("no provider key")
    question = "Does the summary state the sales growth exactly as the source does?"
    judge = vf.judge(question, model, sees=["source"])

    @vf.task
    def source() -> dict[str, int]:
        return {"sales_growth_percent": 8}

    @vf.task(verify=[judge])
    def faithful(source: dict[str, int]) -> str:
        return "Sales grew 8% this year."

    @vf.task(verify=[judge])
    def wrong(source: dict[str, int]) -> str:
        return "Sales grew 12% this year."

    store = tmp_path / "runs.db"
    report = vf.run(vf.Flow("live", [source, faithful, wrong]), store=store)

    assert report.tasks["faithful"] == "verified"
    assert report.tasks["wrong"] == "failed"
    with closing(sqlite3.connect(store)) as conn:
        rows = conn.execute(
            "SELECT task, passed, feedback, input_tokens, output_tokens FROM verdicts"
        ).fetchall()
    by_task = {row[0]: row[1:] for row in rows}
    assert by_task["wrong"][0] == 0 and by_task["wrong"][1]
    assert all(row[2] > 0 and row[3] > 0 for row in by_task.values())
