"""Trying a change against earlier runs."""

import importlib
import re
from collections.abc import Callable
from pathlib import Path

import pytest

import vetflow as vf

CHAPTER = Path(__file__).parents[2] / "docs" / "trial.md"


def letters(prompt: str, passes: Callable[[str], bool], asked: list[str]) -> vf.Flow:
    def ask(request: str) -> str:
        asked.append(request)
        return request

    @vf.task(verify=[vf.check(passes, "passes")])
    def write(n: int, ctx: vf.Context) -> str:
        def call(request: str) -> str:
            ctx.record_usage(8, 2, cost=0.5)
            return ask(request)

        return ctx.step("ask", call, request=f"{prompt} {n}")

    @vf.task
    def send(write: str) -> None:
        asked.append("sent")

    return vf.Flow("letters", [write, send])


def test_says_what_got_better_and_worse(tmp_path: Path) -> None:
    store = tmp_path / "s.db"
    asked: list[str] = []
    old = letters("old", lambda text: text != "old 1", asked)
    first, second = (vf.run(old, store=store, n=n).run_id for n in [1, 2])
    asked.clear()
    new = letters("new", lambda text: text != "new 2", asked)

    seen = vf.trial(new, "write", only_look=True, store=store)
    assert asked == []
    assert "2 runs to try write on" in str(seen)
    assert re.search(r"cost +1\n", str(seen))

    trial = vf.trial(new, "write", store=store)
    assert sorted(asked) == ["new 1", "new 2"]
    assert [tried.run for tried in trial.tried] == [second, first]
    [better], [worse] = trial.better, trial.worse
    assert (better.run, worse.run) == (first, second)
    assert better.now is not None
    assert better.now.output == "new 1"
    assert better.now.used["tokens"] == 10
    assert worse.now is not None
    assert "passes" in (worse.now.reason or "")
    assert f"worse, 1 run\n  {second} -> {worse.new_run}" in str(trial)
    assert trial.stopped is None


def test_stops_at_its_budget(tmp_path: Path) -> None:
    store = tmp_path / "s.db"
    asked: list[str] = []
    flow = letters("old", lambda _: True, asked)
    runs = [vf.run(flow, store=store, n=n).run_id for n in range(3)]
    asked.clear()
    budget = vf.budget(steps=1)
    new = letters("new", lambda _: True, asked)
    trial = vf.trial(new, "write", budget=budget, parallel=1, store=store)
    assert asked == ["new 2"]
    assert "2 runs not tried, the trial used up its budget of 1 steps" in str(trial)

    asked.clear()
    vf.trial(new, "write", runs=runs[:1], with_the_rest=True, store=store)
    assert asked == ["new 0", "sent"]

    asked.clear()
    vf.trial(flow, "write", store=store)
    assert asked == [], "the same requests take their old answers"
    vf.trial(flow, "write", fresh=True, store=store)
    assert sorted(asked) == ["old 0", "old 1", "old 2"]


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"last": 0}, "at least 1"),
        ({"parallel": 0}, "at least 1"),
        ({"runs": []}, "at least one id"),
    ],
)
def test_misuse_says_what_is_wrong(
    options: dict[str, int], message: str, tmp_path: Path
) -> None:
    flow = letters("old", lambda _: True, [])
    with pytest.raises(ValueError, match=message):
        vf.trial(flow, "write", store=tmp_path / "s.db", **options)  # type: ignore[arg-type]


def test_the_chapter_shows_what_is_printed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("VETFLOW_STORE", str(tmp_path / "s.db"))
    text = CHAPTER.read_text()
    first, *others = re.findall(r"```python\n(.*?)```", text, re.DOTALL)
    [expected] = re.findall(r"```text\n(.*?)```", text, re.DOTALL)
    (tmp_path / "news.py").write_text(first)
    monkeypatch.syspath_prepend(tmp_path)

    names = vars(importlib.import_module("news"))
    printed = capfd.readouterr().out
    # The ids and the times are others in each run.
    varies = re.compile(r"01[0-9A-Z]{24}|\d+\.\d s")
    assert varies.sub("…", printed) == varies.sub("…", expected)
    *changed, unchanged = others
    for code in changed:
        exec(code, names)
    assert len(names["trial"].better) == 2
    names["PROMPT"] = "A headline for"
    exec(unchanged, names)
    assert names["by_chance"].better == names["by_chance"].worse == []
