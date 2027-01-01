"""The Python examples run end to end, as a reader would run them."""

import collections
import importlib
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path
from typing import Any

import history
import pytest

import vetflow as vf

EXAMPLES = Path(__file__).resolve().parents[2] / "examples"


def run_example(name: str, *args: str, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(
        [sys.executable, str(EXAMPLES / name), *args],
        capture_output=True,
        text=True,
        timeout=120,
        env={**os.environ, **(env or {})},
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def summaries(folder: Path, *args: str) -> subprocess.CompletedProcess[str]:
    """Runs the summaries demo with its store and its files in ``folder``."""
    return subprocess.run(
        [sys.executable, str(EXAMPLES / "summaries.py"), "--folder", folder, *args],
        capture_output=True,
        text=True,
        timeout=120,
        env={**os.environ, "VETFLOW_STORE": str(folder / "runs.db")},
    )


def test_etl_example_runs(tmp_path: Path) -> None:
    run_example("etl.py", str(tmp_path / "etl.db"))


def test_sales_example_loads_the_same_rows_when_run_twice(tmp_path: Path) -> None:
    run_example("sales_etl.py", "2026-12-01", str(tmp_path))
    run_example("sales_etl.py", "2026-12-01", str(tmp_path))

    with closing(sqlite3.connect(tmp_path / "sales.db")) as db:
        (rows,) = db.execute("SELECT count(*) FROM sales_daily").fetchone()
    assert rows == 3


def pipeline(name: str, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    """The flow and the steps of one of the pipelines that are measured next to
    Airflow. All of them give their files the same names."""
    monkeypatch.syspath_prepend(EXAMPLES.parent / "benchmarks" / name)
    for module in ["in_vetflow", "steps"]:
        monkeypatch.delitem(sys.modules, module, raising=False)
    return importlib.import_module("in_vetflow"), importlib.import_module("steps")


def test_the_warehouse_of_the_benchmarks_audits_good_and_bad_days(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    in_vetflow, steps = pipeline("warehouse", monkeypatch)

    steps.make_sources(tmp_path, orders=1_000)
    store = tmp_path / "runs.db"

    def run(day: str) -> str:
        flow = in_vetflow.flow
        return vf.run(flow, folder=str(tmp_path), day=day, store=store).state

    assert run("2026-12-01") == "succeeded"
    assert run("2026-12-01") == "succeeded"
    monkeypatch.setattr(steps, "find", lambda folder, source: 1 / 0)
    assert run("2026-12-02") == "failed"

    with closing(sqlite3.connect(tmp_path / "warehouse.db")) as db:
        audit = db.execute("SELECT day, state FROM audit ORDER BY day").fetchall()
        (kept,) = db.execute("SELECT count(*) FROM orders").fetchone()
        (refused,) = db.execute("SELECT count(*) FROM refused").fetchone()
    assert audit == [("2026-12-01", "succeeded"), ("2026-12-02", "failed")]
    assert (kept, refused) == (990, 10)


def test_the_invoices_of_the_benchmarks_wait_for_the_file_of_the_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    in_vetflow, steps = pipeline("invoices", monkeypatch)

    def run(day: str) -> vf.Report:
        store = tmp_path / "runs.db"
        return vf.run(in_vetflow.flow, folder=str(tmp_path), day=day, store=store)

    for day in ["2026-12-27", "2026-12-28"]:
        steps.make_invoices(tmp_path / f"{day}.csv", invoices=100)
    sunday, monday = run("2026-12-27"), run("2026-12-28")
    assert (sunday.state, sunday.tasks["weekly_report"]) == ("succeeded", "skipped")
    assert (monday.state, monday.tasks["weekly_report"]) == ("succeeded", "done")
    assert not (tmp_path / "operations.txt").exists()

    # Without waiting the three minutes.
    monkeypatch.setattr(steps, "invoices_of", lambda folder, day: 1 / 0)
    assert run("2026-12-29").state == "failed"
    told = (tmp_path / "operations.txt").read_text()
    assert told == "no invoices on 2026-12-29\n"
    assert (tmp_path / "analysts.txt").read_text().count("\n") == 2


@pytest.mark.skipif(sys.platform == "win32", reason="its commands are for sh")
def test_the_trips_of_the_benchmarks_catch_up_and_are_ranked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    monkeypatch.setenv("SOURCE", source.as_uri())
    monkeypatch.setenv("FOLDER", str(tmp_path))
    in_vetflow, steps = pipeline("trips", monkeypatch)
    store = tmp_path / "runs.db"

    def catch_up() -> list[str]:
        days = ("2026-01-01", "2026-03-31")
        done = vf.backfill(in_vetflow.trips, *days, every="1mo", store=store)
        return [month.state for month in done]

    for month in ["2026-01", "2026-03"]:
        steps.make_trips(source / f"{month}.csv.gz", trips=1_000)
    assert catch_up() == ["succeeded", "failed", "succeeded"]
    steps.make_trips(source / "2026-02.csv.gz", trips=1_000)
    assert catch_up() == ["succeeded"] * 3
    assert vf.run(in_vetflow.ranking, store=store).ok
    with closing(sqlite3.connect(tmp_path / "trips.db")) as db:
        (months,) = db.execute("SELECT count(DISTINCT month) FROM months").fetchone()
        (zones,) = db.execute("SELECT count(*) FROM ranking").fetchone()
    assert (months, zones) == (3, 10)
    assert not list(tmp_path.glob("*.gz")), "the last task removes them"


def test_weather_example_takes_its_second_run_from_the_cache(tmp_path: Path) -> None:
    saved = {"WEATHER_SAVED": str(EXAMPLES / "weather")}

    first = run_example("weather.py", "2026-12-14", str(tmp_path), env=saved)
    second = run_example("weather.py", "2026-12-14", str(tmp_path), env=saved)

    assert "downloading Madrid" in first
    assert "downloading" not in second
    report = (tmp_path / "weather-2026-12-14.md").read_text()
    assert "| 2026-12-14 |" in report


def test_summaries_example_resumes_after_a_crash_without_repeating_calls(
    tmp_path: Path,
) -> None:
    store = tmp_path / "runs.db"
    calls = tmp_path / "calls.log"

    crashed = summaries(tmp_path, "--crash")
    assert crashed.returncode == 1 and "the process dies here" in crashed.stdout
    (run,) = history.vetflow_json(store, "runs")
    before = history.vetflow_json(store, "show", run["id"])["tasks"]
    # At most four tasks run at once, so these are the only ones to do again.
    interrupted = {
        t["task"] for t in before if t["state"] not in ("pending", "done", "verified")
    }
    verified = [t for t in before if t["state"] == "verified"]
    paid = calls.read_text().splitlines()
    assert 0 < len(interrupted) <= 4
    assert len(verified) > 20

    resumed = summaries(tmp_path, run["id"])
    assert resumed.returncode == 0, resumed.stderr
    asked = calls.read_text().splitlines()
    # A question says what it is about, so the same one twice is a repeated call.
    repeated = [q for q, times in collections.Counter(asked).items() if times > 1]
    assert len(repeated) <= 2 * len(interrupted)
    assert len(set(asked)) > len(paid)

    show = history.vetflow_json(store, "show", run["id"])
    after = {t["task"]: t for t in show["tasks"]}
    assert all(after[t["task"]] == t for t in verified)
    written = {name for name, t in after.items() if name.startswith("summary-")}
    assert len(written) == 100
    assert {after[name]["state"] for name in written} == {"verified"}
    # Only a rejection or the crash makes a summary be written again.
    rewritten = {name for name in written if after[name]["attempt"] > 1}
    rejected = {v["task"] for v in show["verdicts"] if not v["passed"]}
    assert rejected
    assert rewritten - interrupted == rejected - interrupted
    assert sum(used["cost"] or 0 for used in show["step_usage"].values()) > 0

    # Another run finds every summary in the cache.
    again = summaries(tmp_path)
    assert again.returncode == 0, again.stderr
    assert calls.read_text().splitlines() == asked
    lines = (tmp_path / "summaries.md").read_text(encoding="utf-8").splitlines()
    assert sum(line.startswith("- [") for line in lines) == 100


def test_components_in_two_languages_do_the_work_of_tasks(tmp_path: Path) -> None:
    rust = ["--edition=2024", "--target=wasm32-wasip2", "-O", "words.rs"]
    tool = Path(sys.executable).with_name("componentize-py")
    world = ["-w", "wasi:cli/command@0.2.0"]
    for build in (
        ["rustc", *rust, "-o", tmp_path / "words.wasm"],
        [tool, *world, "componentize", "longest", "-o", tmp_path / "longest.wasm"],
    ):
        subprocess.run(build, cwd=EXAMPLES / "components", check=True, timeout=120)

    store = str(tmp_path / "runs.db")
    printed = run_example("components/flow.py", str(tmp_path), store)
    assert printed == "9 words, and the longest is Lighthouses\n"
