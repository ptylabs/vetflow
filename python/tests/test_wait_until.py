"""Tasks that ask until something is ready."""

from datetime import timedelta
from pathlib import Path

import pytest
from history import reasons, task

import vetflow as vf


def test_a_file_that_arrives_is_the_output_and_an_empty_result_is_not(
    tmp_path: Path,
) -> None:
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    looked: list[str] = []

    @vf.wait_until(every=0.01, timeout=timedelta(minutes=1))
    def files(day: str) -> list[str] | None:
        looked.append(day)
        if len(looked) == 3:
            (inbox / f"{day}.csv").write_text("1")
        return sorted(str(file) for file in inbox.glob(f"{day}*"))

    @vf.task
    def load(files: list[str]) -> int:
        return len(files)

    store = tmp_path / "runs.db"
    flow = vf.Flow("load", [files, load], project="until-test")
    report = vf.run(flow, day="monday", store=store)
    assert report.state == "succeeded"
    assert report.outputs == {"files": [str(inbox / "monday.csv")], "load": 1}
    assert looked == ["monday"] * 3
    waited = "waiting for an answer, asked every 10ms until "
    assert reasons(store, report.run_id, "files")[0].startswith(waited)


def test_an_async_function_and_a_plain_yes(tmp_path: Path) -> None:
    answers = iter([False, None, 0, "", {}, True])

    async def is_there() -> bool:
        return next(answers)  # type: ignore[return-value]

    there = vf.wait_until(is_there, every=0.001, name="there")
    assert there.name == "there"
    report = vf.run(vf.Flow("f", [there]), store=tmp_path / "runs.db")
    assert report.outputs == {"there": True}


def test_no_answer_in_time_and_an_error_are_told(tmp_path: Path) -> None:
    store = tmp_path / "runs.db"

    def never() -> str | None:
        return None

    late = vf.wait_until(never, every=60, timeout=0.05)
    report = vf.run(vf.Flow("f", [late]), store=store)
    assert report.state == "failed"
    why = task(store, report.run_id, "never")["task"]["reason"]
    assert why == "it was not ready in time, asked every 60s"

    calls: list[int] = []

    @vf.wait_until(every=0.001, retries=1, retry_delay=0)
    def flaky(ctx: vf.Context) -> str:
        calls.append(ctx.attempt)
        if len(calls) == 1:
            raise OSError("the disk is not there")
        return ctx.step("look", lambda: "there")

    report = vf.run(vf.Flow("f", [flaky]), store=store)
    assert calls == [1, 2]
    why = task(store, report.run_id, "flaky")["task"]["reason"]
    assert "cannot make the step `look`" in why


def test_what_it_returns_is_checked_without_the_none(tmp_path: Path) -> None:
    def number() -> int | None:
        return 7

    def wants_number(number: int) -> int:
        return number

    def wants_text(number: str) -> str:
        return number

    waits = vf.wait_until(number, every=1)
    report = vf.run(vf.Flow("f", [waits, vf.task(wants_number)]), store=tmp_path / "s")
    assert report.outputs["wants_number"] == 7
    with pytest.raises(ValueError, match="wants_text"):
        vf.run(vf.Flow("f", [waits, vf.task(wants_text)]), store=tmp_path / "s")
    with pytest.raises(ValueError, match="every must be 0 or more"):
        vf.wait_until(number, every=-1)
