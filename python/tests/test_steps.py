"""Calls that a task makes with ``ctx.step``, which a retry does not repeat."""

import asyncio
import os
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
from contextlib import closing
from pathlib import Path
from typing import Any

import pytest
from history import failure_reason, task, vetflow_json
from pydantic import BaseModel

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


class World:
    """What a task calls. Each answer is new, so one that comes twice was not
    asked for twice."""

    def __init__(self) -> None:
        self.asked: list[str] = []

    def ask(self, what: str) -> str:
        self.asked.append(what)
        return f"{what} #{len(self.asked)}"


@pytest.mark.parametrize("is_async", [False, True])
def test_a_retry_takes_the_answers_it_already_has(store: Path, is_async: bool) -> None:
    world = World()
    tries: list[int] = []

    def book_or_fail(plan: str) -> str:
        assert plan == "plan #1"
        tries.append(1)
        if len(tries) == 1:
            raise ConnectionError("no seats")
        return world.ask("book")

    def plan_for(trip: str) -> str:
        assert trip == "a trip"
        return world.ask("plan")

    @vf.task(name="agent", retries=1)
    def plain(ctx: vf.Context) -> list[str]:
        plan = ctx.step("plan", plan_for, request="a trip")
        return [plan, ctx.step("book", book_or_fail, request=plan)]

    @vf.task(name="agent", retries=1)
    async def asynchronous(ctx: vf.Context) -> list[str]:
        async def plan_later(trip: str) -> str:
            await asyncio.sleep(0)
            return plan_for(trip)

        async def book(plan: str) -> str:
            return book_or_fail(plan)

        plan = await ctx.step_async("plan", plan_later, request="a trip")
        return [plan, await ctx.step_async("book", book, request=plan)]

    flow = vf.Flow("trips", [asynchronous if is_async else plain])
    report = vf.run(flow, store=store)
    assert report.outputs["agent"] == ["plan #1", "book #2"]
    assert world.asked == ["plan", "book"]

    steps = task(store, report.run_id, "agent")["steps"]
    seen = [(s["attempt"], s["step"], s["answer"], s["error"]) for s in steps]
    assert seen == [
        (1, "plan", "plan #1", None),
        (1, "book", None, "ConnectionError: no seats"),
        (2, "book", "book #2", None),
    ]
    assert steps[0]["request"] == "a trip"


def test_another_request_is_another_call(store: Path) -> None:
    world = World()
    attempts: list[int] = []

    @vf.task(retries=1)
    def agent(ctx: vf.Context) -> str:
        attempts.append(1)
        prompt = {"try": len(attempts)}
        answer = ctx.step("ask", lambda _: world.ask("ask"), request=prompt)
        if len(attempts) == 1:
            raise ValueError("again")
        return answer

    report = vf.run(vf.Flow("f", [agent]), store=store)
    assert report.outputs["agent"] == "ask #2"


def test_a_rejected_output_makes_every_call_again(store: Path) -> None:
    world = World()

    second = vf.check(lambda output: output.endswith("#2"))

    @vf.task(verify=[second], on_reject=vf.repair(1))
    def agent(ctx: vf.Context) -> str:
        return ctx.step("ask", lambda: world.ask("ask"))

    report = vf.run(vf.Flow("f", [agent]), store=store)
    assert report.outputs["agent"] == "ask #2"


class Plan(BaseModel):
    days: int
    city: str = "Madrid"


def test_an_answer_comes_back_as_the_type_asked_for(store: Path) -> None:
    answers: list[Any] = [{"days": "many"}, {"days": 3}]
    seen: list[Any] = []

    @vf.task(retries=2)
    def agent(ctx: vf.Context) -> int:
        # The first answer is not a plan, so that step fails and asks again.
        plan = ctx.step("plan", lambda: answers.pop(0), returns=Plan)
        plain = ctx.step("again", lambda: plan)
        seen.append((plan, plain))
        if len(seen) == 1:
            raise ValueError("again")
        return plan.days

    report = vf.run(vf.Flow("f", [agent]), store=store)
    assert report.outputs["agent"] == 3
    # Without ``returns`` it is plain data, the first time too.
    assert seen == [(Plan(days=3), {"days": 3, "city": "Madrid"})] * 2


def test_usage_goes_to_the_step_it_was_recorded_in(store: Path) -> None:
    @vf.task
    async def agent(ctx: vf.Context) -> None:
        async def ask(tokens: int) -> None:
            await asyncio.sleep(0.01)
            ctx.record_usage(tokens, 1, cost=0.5)
            ctx.record_usage(tokens, 1)

        await asyncio.gather(
            ctx.step_async("one", lambda: ask(10)),
            ctx.step_async("two", lambda: ask(20)),
        )
        ctx.step("free", lambda: None)

    report = vf.run(vf.Flow("f", [agent]), store=store)
    steps = task(store, report.run_id, "agent")["steps"]
    usage = {s["step"]: s["usage"] for s in steps}
    assert usage == {
        "one": {"input_tokens": 20, "output_tokens": 2, "cost": 0.5},
        "two": {"input_tokens": 40, "output_tokens": 2, "cost": 0.5},
        "free": None,
    }
    total = vetflow_json(store, "show", report.run_id)["step_usage"]["agent"]
    assert total == {"input_tokens": 60, "output_tokens": 4, "cost": 1.0}


@pytest.mark.parametrize(
    ("use", "why"),
    [
        (lambda ctx: ctx.record_usage(1, 1), "only works inside the call of a step"),
        (
            lambda ctx: [ctx.step("ask", lambda: 1), ctx.record_usage(1, 1)],
            "only works inside the call of a step",
        ),
        (lambda ctx: ctx.step("", lambda: 1), "a step needs a name"),
        (lambda ctx: ctx.step("ask", lambda: float("nan")), "the answer of ask"),
        (
            lambda ctx: ctx.step("ask", lambda _: 1, request=2**70),
            "the request of ask",
        ),
        (
            lambda ctx: ctx.step("ask", lambda: 1, request="a question"),
            "the call of step ask receives its request",
        ),
    ],
)
def test_misuse_says_what_is_wrong(store: Path, use: Any, why: str) -> None:
    @vf.task
    def agent(ctx: vf.Context) -> None:
        use(ctx)

    report = vf.run(vf.Flow("f", [agent]), store=store)
    assert why in failure_reason(store, report.run_id, "agent")


def test_a_secret_in_an_answer_is_not_stored(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SERVICE_KEY", "hunter2-hunter2")

    @vf.task(secrets={"key": vf.secret.env("SERVICE_KEY")})
    def agent(key: vf.Secret, ctx: vf.Context) -> str:
        answer = ctx.step("ask", lambda: f"your key is {key.expose()}")
        # The first attempt sees what any later one would.
        return "same" if answer == "your key is [redacted]" else "different"

    report = vf.run(vf.Flow("f", [agent]), store=store)
    [step] = task(store, report.run_id, "agent")["steps"]
    assert step["answer"] == "your key is [redacted]"
    assert report.outputs["agent"] == "same"


def test_a_step_that_outlives_its_attempt_is_not_stored(store: Path) -> None:
    ended: list[str] = []

    @vf.task(timeout=0.2)
    def agent(ctx: vf.Context) -> None:
        try:
            ctx.step("slow", lambda: time.sleep(0.6))
        except RuntimeError as err:
            ended.append(str(err))

    @vf.task(run_if="all_done")
    def after(agent: None, failures: vf.Failures) -> None:
        time.sleep(0.8)

    report = vf.run(vf.Flow("f", [agent, after]), store=store)
    assert task(store, report.run_id, "agent")["steps"] == []
    assert ended == ["the attempt is over, so step `slow` was not stored"]


KILLED = """
import sys, time
from pathlib import Path
import vetflow as vf

folder = Path(sys.argv[1])

def call(name):
    with (folder / "calls").open("a") as calls:
        calls.write(name + "\\n")
    return name

@vf.task
def agent(ctx: vf.Context) -> list:
    answers = [ctx.step("ask", lambda i: call(str(i)), request=i) for i in range(5)]
    if not (folder / "resumed").exists():
        (folder / "ready").touch()
        time.sleep(60)
    return answers + [ctx.step("last", lambda: call("last"))]

flow = vf.Flow("killed", [agent])
"""


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGKILL")
def test_a_killed_task_goes_on_without_repeating_its_calls(tmp_path: Path) -> None:
    (tmp_path / "agents.py").write_text(textwrap.dedent(KILLED))
    script = "from agents import *; vf.run(flow, store=folder / 'runs.db')"
    child = subprocess.Popen(
        [sys.executable, "-c", script, str(tmp_path)],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(tmp_path)},
    )
    deadline = time.monotonic() + 30
    while not (tmp_path / "ready").exists():
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.02)
    child.send_signal(signal.SIGKILL)
    child.wait()

    (tmp_path / "resumed").touch()
    store = tmp_path / "runs.db"
    [run] = vetflow_json(store, "runs")
    # The killed process still holds the run for 30 seconds, so its time is
    # taken as over.
    with closing(sqlite3.connect(store)) as db, db:
        db.execute("UPDATE active_runs SET lease_until = 0")
    script = f"""
from agents import *
report = vf.resume(flow, {run["id"]!r}, store=folder / "runs.db")
assert report.outputs["agent"] == ["0", "1", "2", "3", "4", "last"]
"""
    subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)], cwd=tmp_path, check=True
    )
    calls = (tmp_path / "calls").read_text().split()
    assert calls == ["0", "1", "2", "3", "4", "last"]
