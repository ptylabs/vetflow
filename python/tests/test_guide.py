"""The code of docs/from-airflow.md, run as it is written there."""

import importlib
import re
import sys
from pathlib import Path
from typing import Any

import pytest

import vetflow as vf

GUIDE = Path(__file__).parents[2] / "docs" / "from-airflow.md"


def read_guide(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """All that the chapter defines, in a folder with the files that it reads."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("VETFLOW_STORE", str(tmp_path / "store.db"))
    for folder in ["source", "inbox"]:
        (tmp_path / folder).mkdir()
    for month in ["2026-01", "2026-03"]:
        (tmp_path / "source" / f"{month}.csv").write_text("a\nb\n")
    (tmp_path / "shop.password").write_text("hunter2")
    code = re.findall(r"```python\n(.*?)```", GUIDE.read_text(), re.DOTALL)
    # As a file, since vetflow reads the source of each task.
    (tmp_path / "moved_from_airflow.py").write_text("\n\n".join(code))
    monkeypatch.syspath_prepend(tmp_path)
    return vars(importlib.import_module("moved_from_airflow"))


@pytest.mark.skipif(sys.platform == "win32", reason="its commands are for sh")
def test_the_chapter_does_what_it_says(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    guide = read_guide(tmp_path, monkeypatch)
    # It printed the total, and then how each month of the backfill went.
    printed = capfd.readouterr().out.split("\n")
    assert printed[0] == "49"
    assert [line.split()[-1] for line in printed[1:4]] == [
        "succeeded",
        "failed",
        "succeeded",
    ]
    assert not list(Path().glob("2026-*.csv")), "the last task removes them"
    Path("source/2026-02.csv").write_text("a\nb\nc\n")
    again = vf.backfill(
        guide["trips"], "2026-01-01", "2026-03-31", every="1mo", parallel=3
    )
    assert [done.state for done in again] == ["succeeded"] * 3

    orders = vf.run(guide["orders"], day="2026-12-01")
    assert orders.tasks["call_the_manager"] == "skipped"
    assert orders.outputs["file_it"] == "filed"

    Path("inbox/2026-12-01.csv").write_text("a\nb\n")
    assert vf.run(guide["inbox"], day="2026-12-01").outputs["load"] == 2

    assert vf.run(guide["careful"], day="2026-12-01").ok
    assert not Path("operations.txt").exists() and not Path("team.txt").exists()
    Path("inbox/2026-12-02.csv").mkdir()
    bad = vf.run(guide["careful"], day="2026-12-02")
    assert bad.state == "failed"
    assert Path("operations.txt").exists()
    assert Path("team.txt").read_text() == f"{bad.run_id} ended as failed"

    assert vf.run(guide["ranking"]).ok
    shop = vf.run(guide["shop"])
    assert shop.outputs["connect"] == "connected with 7 characters"
