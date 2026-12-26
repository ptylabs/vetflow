"""``vf.backfill``, one run for each interval of a range of dates."""

from datetime import date
from pathlib import Path
from typing import Any

import pytest

import vetflow as vf


def test_a_backfill_runs_the_days_that_are_missing(tmp_path: Path) -> None:
    loaded: list[str] = []
    broken = {"2026-11-02"}

    @vf.task
    def load(interval_start: str, interval_end: str, city: str) -> str:
        loaded.append(interval_start)
        if interval_start[:10] in broken:
            raise RuntimeError("the source has no such day")
        return f"{city} until {interval_end}"

    flow = vf.Flow("sales", [load], project="backfill-test")

    def november() -> list[vf.Interval]:
        return vf.backfill(
            flow,
            date(2026, 11, 1),
            "2026-11-03",
            tz="Europe/Madrid",
            store=tmp_path / "runs.db",
            city="Madrid",
        )

    first = november()
    assert [day.ok for day in first] == [True, False, True]
    assert first[0].start == "2026-11-01T00:00:00+01:00"
    assert first[0].end == first[1].start
    assert len(loaded) == 3

    loaded.clear()
    broken.clear()
    second = november()
    assert [day.ok for day in second] == [True, True, True]
    assert loaded == ["2026-11-02T00:00:00+01:00"]
    assert second[0].run_id == first[0].run_id


def test_a_backfill_that_makes_no_sense_is_refused(tmp_path: Path) -> None:
    @vf.task
    def load(interval_start: str, start: str) -> str:
        return interval_start + start

    flow = vf.Flow("sales", [load], project="backfill-test")

    def refuse(error: type[Exception], match: str, end: str, **more: Any) -> None:
        with pytest.raises(error, match=match):
            vf.backfill(flow, "2026-11-02", end, store=tmp_path / "runs.db", **more)

    refuse(TypeError, "start", "2026-11-03")
    refuse(
        TypeError,
        "interval_start is given by vetflow",
        "2026-11-03",
        interval_start="x",
    )
    refuse(ValueError, "before 2026-11-02", "2026-11-01", start="x")
    refuse(ValueError, "`often` is not a length", "2026-11-03", every="often", start="")
    refuse(ValueError, "at least 1", "2026-11-03", parallel=0, start="x")


def test_a_schedule_gives_the_interval_it_covers() -> None:
    @vf.task
    def load(interval_start: str) -> str:
        return interval_start

    flow = vf.Flow("sales", [load], project="backfill-test")
    with pytest.raises(TypeError, match="interval_start"):
        flow.schedule("0 0 * * *")
    flow.schedule("0 0 * * *", interval=True)


def test_a_flow_that_ignores_its_interval_is_refused(tmp_path: Path) -> None:
    @vf.task
    def load() -> str:
        return "always the same"

    flow = vf.Flow("sales", [load], project="backfill-test")
    with pytest.raises(TypeError, match="every run would do the same"):
        vf.backfill(flow, "2026-11-01", "2026-11-02", store=tmp_path / "runs.db")
