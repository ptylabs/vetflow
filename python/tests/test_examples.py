"""The Python examples run end to end, as a reader would run them."""

import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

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


def test_etl_example_runs(tmp_path: Path) -> None:
    run_example("etl.py", str(tmp_path / "etl.db"))


def test_sales_example_loads_the_same_rows_when_run_twice(tmp_path: Path) -> None:
    run_example("sales_etl.py", "2026-12-01", str(tmp_path))
    run_example("sales_etl.py", "2026-12-01", str(tmp_path))

    with closing(sqlite3.connect(tmp_path / "sales.db")) as db:
        (rows,) = db.execute("SELECT count(*) FROM sales_daily").fetchone()
    assert rows == 3


def test_weather_example_takes_its_second_run_from_the_cache(tmp_path: Path) -> None:
    saved = {"WEATHER_SAVED": str(EXAMPLES / "weather")}

    first = run_example("weather.py", "2026-12-14", str(tmp_path), env=saved)
    second = run_example("weather.py", "2026-12-14", str(tmp_path), env=saved)

    assert "downloading Madrid" in first
    assert "downloading" not in second
    report = (tmp_path / "weather-2026-12-14.md").read_text()
    assert "| 2026-12-14 |" in report
