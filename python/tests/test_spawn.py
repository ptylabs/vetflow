"""Tasks that a running task adds to its run with ``ctx.spawn``."""

import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from subprocess import run
from typing import Any

import pytest
from history import failure_reason

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@dataclass
class Step:
    tool: str
    times: int


@vf.task
def plan(goal: str, ctx: vf.Context) -> str:
    ctx.spawn(do_step, Step("read", 1))
    ctx.spawn("do_step", {"tool": "write", "times": 2})
    return goal


@vf.task(spawned_by=plan)
def do_step(step: Step) -> str:
    # The input arrives as the object its type hint says.
    return step.tool * step.times


@vf.task
def report(do_step: list[str]) -> str:
    return " ".join(do_step)


def vetflow(store: Path, *args: str) -> None:
    command = [sys.executable, "-m", "vetflow", "--store", str(store), *args]
    run(command, check=True, capture_output=True)


def test_what_a_task_spawns_runs_and_gives_a_list(store: Path) -> None:
    flow = vf.Flow("agent", [plan, do_step, report])
    done = vf.run(flow, store=store, goal="tidy up")
    assert done.ok
    assert done.outputs["report"] == "read writewrite"
    assert done.tasks["do_step[1]"] == "done"
    assert "plan --> do_step" in flow.to_mermaid()


@pytest.mark.parametrize("is_async", [False, True])
def test_an_agent_decides_each_step_from_the_last_one(
    store: Path, is_async: bool
) -> None:
    @vf.task
    def start(ctx: vf.Context) -> None:
        ctx.spawn("think", 27)

    def next_step(number: int, ctx: vf.Context) -> int:
        if number > 1:
            ctx.spawn("think", number // 3)
        return number

    async def next_step_async(number: int, ctx: vf.Context) -> int:
        return next_step(number, ctx)

    body: Callable[..., Any] = next_step_async if is_async else next_step
    think = vf.task(body, name="think", spawned_by=start)
    done = vf.run(vf.Flow("agent", [start, think]), store=store)
    assert done.outputs["think"] == [27, 9, 3, 1]


def test_a_plan_is_approved_before_its_steps_run(store: Path) -> None:
    ran: list[int] = []

    @vf.task(verify=[vf.approve(by="ops")])
    def risky(ctx: vf.Context) -> None:
        ctx.spawn("act", 1)

    @vf.task(spawned_by="risky")
    def act(number: int) -> None:
        ran.append(number)

    flow = vf.Flow("agent", [risky, act])
    waiting = vf.run(flow, store=store)
    assert waiting.state == "waiting"
    assert waiting.tasks["act[0]"] == "pending"
    assert ran == []

    vetflow(store, "approve", f"{waiting.run_id}/risky")
    assert vf.resume(flow, waiting.run_id, store=store).ok
    assert ran == [1]


def test_the_input_goes_to_the_named_parameter(store: Path) -> None:
    @vf.task
    def numbers(ctx: vf.Context) -> None:
        for number in range(3):
            ctx.spawn("scale", number)

    @vf.task(spawned_by=[numbers], item="number", tolerate=1)
    def scale(number: int, factor: int) -> int:
        if number == 0:
            raise ValueError("nothing to scale")
        return number * factor

    flow = vf.Flow("scale", [numbers, scale])
    assert vf.run(flow, store=store, factor=10).outputs["scale"] == [10, 20]
    with pytest.raises(TypeError, match="needs the run parameters factor"):
        vf.run(flow, store=store)


def test_a_judge_can_see_what_the_instance_was_given() -> None:
    model = vf.anthropic("claude-sonnet-5-5")

    def judged(sees: str) -> vf.Task:
        judge = vf.judge("Did it do the step?", model, sees=[sees])
        return vf.task(lambda step: step, name="act", spawned_by=plan, verify=[judge])

    vf.Flow("agent", [plan, judged("step")])
    with pytest.raises(TypeError, match="sees `plan`"):
        vf.Flow("agent", [plan, judged("plan")])


@pytest.mark.parametrize(
    ("task", "value", "reason"),
    [
        ("report", 1, "`bad` cannot spawn `report`"),
        ("do_step", float("nan"), "the input for do_step with NaN"),
        ("do_step", 1, "`bad` cannot spawn `do_step`"),
    ],
)
def test_a_wrong_spawn_fails_the_task_with_the_reason(
    store: Path, task: str, value: object, reason: str
) -> None:
    @vf.task
    def bad(ctx: vf.Context) -> None:
        ctx.spawn(task, value)

    flow = vf.Flow("agent", [plan, do_step, report, bad])
    failed = vf.run(flow, store=store, goal="none")
    assert failed.tasks["bad"] == "failed"
    assert reason in failure_reason(store, failed.run_id, "bad")


def test_the_flow_limits_what_is_spawned(store: Path) -> None:
    flow = vf.Flow("agent", [plan, do_step], max_instances=1)
    failed = vf.run(flow, store=store, goal="none")
    assert "more than 1 instances" in failure_reason(store, failed.run_id, "plan")
    assert "do_step[0]" not in failed.tasks


def test_wrong_declarations_are_refused() -> None:
    @vf.task(spawned_by=plan)
    def between(a: int, b: int) -> int:
        return a + b

    @vf.task(spawned_by=plan)
    def nothing(ctx: vf.Context) -> None: ...

    @vf.task(spawned_by=plan, item="report")
    def taken(report: str, step: Step) -> None: ...

    with pytest.raises(TypeError, match=r"is spawned by plan .* are a, b"):
        vf.Flow("agent", [plan, between])
    with pytest.raises(TypeError, match="could be are none"):
        vf.Flow("agent", [plan, nothing])
    with pytest.raises(TypeError, match="already gets"):
        vf.Flow("agent", [plan, do_step, report, taken])
    with pytest.raises(TypeError, match="no parameter city"):
        vf.task(lambda step: step, name="t", spawned_by=plan, item="city")
    with pytest.raises(ValueError, match="tolerate"):
        vf.task(lambda step: step, name="t", spawned_by=plan, tolerate=-1)
    with pytest.raises(TypeError, match="need spawned_by"):
        vf.task(lambda step: step, name="t", tolerate=1)
