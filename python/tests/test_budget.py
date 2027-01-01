"""Limits on what a task or a run may use, with ``vf.budget``."""

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import pytest
from history import failure_reason, vetflow_json

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


class Model:
    """Answers with the number of the call, for 100 tokens and 0.1 each."""

    def __init__(self) -> None:
        self.calls = 0

    def ask(self, ctx: vf.Context, question: int, cost: float | None = 0.1) -> int:
        def call(_question: int) -> int:
            self.calls += 1
            ctx.record_usage(90, 10, cost)
            return self.calls

        return ctx.step("ask", call, request=question)


@pytest.mark.parametrize(
    ("budget", "calls", "what"),
    [
        (vf.budget(steps=3), 3, "3 steps"),
        (vf.budget(tokens=150), 2, "150 tokens"),
        (vf.budget(cost=0.15, steps=50), 2, "0.15 in cost"),
    ],
)
def test_an_agent_that_loops_is_stopped(
    store: Path, budget: vf.Budget, calls: int, what: str
) -> None:
    model = Model()

    @vf.task(retries=3, budget=budget)
    def agent(ctx: vf.Context) -> None:
        for question in range(100):
            model.ask(ctx, question)

    report = vf.run(vf.Flow("f", [agent]), store=store)

    assert report.tasks == {"agent": "failed"}
    assert model.calls == calls
    reason = failure_reason(store, report.run_id, "agent")
    assert reason == f"BudgetExceeded: the task used up its budget of {what}"
    show = vetflow_json(store, "show", report.run_id)
    assert show["tasks"][0]["attempt"] == 1
    (used,) = show["budgets"]
    assert used["used"]["steps"] == calls


def test_an_agent_can_return_what_it_has(store: Path) -> None:
    model = Model()

    @vf.task(budget=vf.budget(steps=2))
    async def agent(ctx: vf.Context) -> list[int]:
        async def ask() -> int:
            model.calls += 1
            return model.calls

        answers: list[int] = []
        try:
            while True:
                answers.append(await ctx.step_async("ask", ask))
        except vf.BudgetExceeded:
            return answers

    report = vf.run(vf.Flow("f", [agent]), store=store)

    assert report.outputs["agent"] == [1, 2]


def test_a_flow_has_one_budget_for_all_its_tasks(store: Path) -> None:
    model = Model()

    @vf.task
    def first(ctx: vf.Context) -> int:
        return model.ask(ctx, 1)

    @vf.task
    def second(first: int, ctx: vf.Context) -> int:
        return model.ask(ctx, 2)

    flow = vf.Flow("f", [first, second], budget=vf.budget(tokens=100))
    report = vf.run(flow, store=store)

    assert report.tasks == {"first": "done", "second": "failed"}
    assert "the run used up its budget of 100 tokens" in failure_reason(
        store, report.run_id, "second"
    )


def test_a_cost_budget_needs_to_know_what_the_calls_cost(store: Path) -> None:
    model = Model()

    @vf.task(budget=vf.budget(cost=1))
    def agent(ctx: vf.Context) -> None:
        for question in range(100):
            model.ask(ctx, question, cost=None)

    report = vf.run(vf.Flow("f", [agent]), store=store)

    assert model.calls == 1
    assert "recorded tokens without their cost" in failure_reason(
        store, report.run_id, "agent"
    )


def test_time_stops_an_attempt_that_is_running(store: Path) -> None:
    @vf.task(retries=3, budget=vf.budget(seconds=0.2))
    async def slow() -> None:
        await asyncio.sleep(30)

    started = time.monotonic()
    report = vf.run(vf.Flow("f", [slow]), store=store)

    assert time.monotonic() - started < 10
    assert report.tasks == {"slow": "failed"}
    assert (
        failure_reason(store, report.run_id, "slow")
        == "the task used up its budget of 200ms"
    )


def test_a_judge_is_not_asked_once_the_budget_is_used_up(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asked: list[str] = []

    def ask(model: Any, prompt: str) -> Any:
        asked.append(prompt)
        return json.loads('{"pass": false, "reason": "too short"}'), (90, 10)

    monkeypatch.setattr("vetflow._judge._ask_openai", ask)
    checked: list[int] = []

    def looks_right(output: str) -> bool:
        checked.append(1)
        return True

    @vf.task(
        budget=vf.budget(tokens=200),
        verify=[
            vf.check(looks_right),
            vf.judge("Is it good?", vf.openai("small", base_url="http://localhost:1")),
        ],
        on_reject=vf.repair(10),
    )
    def text() -> str:
        return "hello"

    report = vf.run(vf.Flow("f", [text]), store=store)

    assert report.tasks == {"text": "failed"}
    assert len(asked) == 2
    # A check calls nobody, so it still runs.
    assert len(checked) == 3
    reason = failure_reason(store, report.run_id, "text")
    used_up = "BudgetExceeded: the task used up its budget of 200 tokens"
    assert reason == f"verifier `judge`: {used_up}"


@pytest.mark.parametrize(
    ("limits", "message"),
    [
        ({}, "at least one limit"),
        ({"tokens": 0}, "tokens must be a whole number of at least 1, not 0"),
        ({"steps": 1.5}, "steps must be a whole number"),
        ({"steps": True}, "steps must be a whole number"),
        ({"cost": 0}, "cost must be above 0, not 0"),
        ({"seconds": -1}, "seconds must be above 0"),
        ({"seconds": float("inf")}, "seconds must be above 0"),
    ],
)
def test_bad_limits_are_refused_where_they_are_written(
    limits: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        vf.budget(**limits)


def test_a_budget_that_is_not_one_is_refused() -> None:
    wrong: Any = 100
    with pytest.raises(TypeError, match=r"text: budget takes vf.budget"):
        vf.task(budget=wrong, name="text")(lambda: "hello")
    with pytest.raises(TypeError, match=r"f: budget takes vf.budget"):
        vf.Flow("f", [], budget=wrong)
