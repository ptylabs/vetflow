"""Seeing what a flow sends before it sends it."""

import asyncio
import importlib
import re
from pathlib import Path

import pydantic
import pytest

import vetflow as vf

CHAPTER = Path(__file__).parents[2] / "docs" / "preview.md"


class Hotel(pydantic.BaseModel):
    name: str
    stars: int


def trip(asked: list[object], stars: object = 3) -> vf.Flow:
    def ask(request: str) -> str:
        asked.append(request)
        return f"plan for {request}"

    def find(plan: str) -> dict[str, object]:
        asked.append(plan)
        return {"name": "Centro", "stars": stars}

    @vf.task(budget=vf.budget(tokens=100, steps=5))
    def travel(city: str, ctx: vf.Context) -> Hotel:
        def call(request: str) -> str:
            ctx.record_usage(20, 5, cost=0.25)
            return ask(request)

        plan = ctx.step("plan", call, request=city)
        return ctx.step("hotel", find, request=plan, returns=Hotel)

    return vf.Flow("trip", [travel])


def test_shows_each_call_before_it_is_made(tmp_path: Path) -> None:
    asked: list[object] = []
    first = vf.preview(trip(asked), store=tmp_path / "s.db", city="Lugo")
    assert asked == []
    [call] = first.calls
    assert (call.task, call.step, call.request) == ("travel", "plan", "Lugo")
    assert call.returns is None
    assert call.budgets[0]["limits"]["tokens"] == 100
    assert first.report.state == "paused"
    text = str(first)
    assert "travel calls plan\n" in text
    assert "0 of 100 tokens" in text
    assert "\n  Lugo" in text

    second = first.go_on()
    assert asked == ["Lugo"]
    [made] = second.made
    assert (made.answer, made.error) == ("plan for Lugo", None)
    assert made.usage is not None
    assert made.usage["cost"] == 0.25
    assert "20 tokens in, 5 out, cost 0.25" in str(second)
    [call] = second.calls
    assert (call.request, call.returns) == ("plan for Lugo", "Hotel")
    assert "the answer has to be Hotel" in str(call)

    last = second.go_on()
    assert last.calls == []
    assert last.report.ok
    assert last.report.outputs["travel"] == {"name": "Centro", "stars": 3}
    assert asked == ["Lugo", "plan for Lugo"]


def test_an_answer_of_another_type_is_told(tmp_path: Path) -> None:
    flow = trip([], stars="many")
    seen = vf.preview(flow, store=tmp_path / "s.db", city="Lugo").go_on().go_on()
    [made] = seen.made
    assert made.answer is None
    assert made.error is not None
    assert "stars" in made.error
    assert "failed with" in str(made)
    assert seen.report.state == "failed"


def test_makes_only_the_calls_that_are_chosen(tmp_path: Path) -> None:
    asked: list[str] = []

    async def ask(request: dict[str, str]) -> str:
        asked.append(request["ask"])
        await asyncio.sleep(0.1)
        return request["ask"]

    @vf.task
    async def both(ctx: vf.Context) -> list[str]:
        names = ["one", "two"]
        return await asyncio.gather(
            *(ctx.step_async(name, ask, request={"ask": name}) for name in names)
        )

    flow = vf.Flow("both", [both])
    first = vf.preview(flow, store=tmp_path / "s.db")
    one, two = first.calls
    assert [one.step, two.step] == ["one", "two"]
    assert '  {\n    "ask": "one"\n  }' in str(one)

    second = first.go_on(two)
    assert asked == ["two"]
    assert [call.step for call in second.calls] == ["one"]
    assert [call.answer for call in second.made] == ["two"]
    with pytest.raises(ValueError, match="only makes calls that this preview shows"):
        second.go_on(two)

    report = second.finish()
    assert report.ok
    assert asked == ["two", "one"]


def test_a_step_without_a_request(tmp_path: Path) -> None:
    @vf.task
    def now(ctx: vf.Context) -> str:
        return ctx.step("now", lambda: "noon")

    seen = vf.preview(vf.Flow("now", [now]), store=tmp_path / "s.db")
    assert "without a request" in str(seen)


def test_the_chapter_shows_what_is_printed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("VETFLOW_STORE", str(tmp_path / "s.db"))
    text = CHAPTER.read_text()
    start, second, chosen = re.findall(r"```python\n(.*?)```", text, re.DOTALL)
    [expected] = re.findall(r"```text\n(.*?)```", text, re.DOTALL)
    (tmp_path / "maintenance.py").write_text(start)
    monkeypatch.syspath_prepend(tmp_path)

    names = vars(importlib.import_module("maintenance"))
    printed = capfd.readouterr().out
    assert re.sub(r"run \w+", "run", printed) == re.sub(r"run \w+", "run", expected)
    exec(second, names)
    assert "report calls title" in capfd.readouterr().out
    exec(chosen, names)
    assert names["preview"].report.ok
