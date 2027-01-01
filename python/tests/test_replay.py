"""Running a finished run again with the answers it recorded."""

from pathlib import Path
from typing import Any

import pytest
from history import failure_reason, vetflow_json

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


def agent_flow(prompt: str, asked: list[str]) -> vf.Flow:
    def ask(what: str) -> str:
        asked.append(what)
        return f"{what} #{len(asked)}"

    @vf.task(retries=1)
    async def agent(topic: str, ctx: vf.Context) -> str:
        async def call(request: list[str]) -> str:
            return ask(request[0])

        return await ctx.step_async("write", call, request=[prompt, topic])

    @vf.task(verify=[vf.check(lambda text: text != "")])
    def title(agent: str, ctx: vf.Context) -> str:
        return ctx.step("title", lambda _: ask("title"), request=agent)

    return vf.Flow("f", [agent, title])


def test_a_replay_gives_the_same_outputs_without_calls(store: Path) -> None:
    asked: list[str] = []
    flow = agent_flow("a draft", asked)
    first = vf.run(flow, store=store, topic="trains")

    again = vf.replay(flow, first.run_id, store=store)

    assert again.run_id != first.run_id
    assert again.outputs == first.outputs
    assert again.tasks == first.tasks
    assert asked == ["a draft", "title"]
    shown = vetflow_json(store, "show", again.run_id)
    assert shown["replay"] == {"run": first.run_id, "from": None, "live": False}


def test_a_changed_prompt_stops_the_replay_unless_calls_are_allowed(
    store: Path,
) -> None:
    asked: list[str] = []
    first = vf.run(agent_flow("a draft", asked), store=store, topic="trains")
    changed = agent_flow("a poem", asked)

    stopped = vf.replay(changed, first.run_id, store=store)
    assert stopped.tasks == {"agent": "failed", "title": "cancelled"}
    reason = failure_reason(store, stopped.run_id, "agent")
    assert reason.startswith("step `write` made a call that run")
    assert len(asked) == 2

    live = vf.replay(changed, first.run_id, live=True, store=store)
    assert live.outputs["agent"] == "a poem #3"
    assert asked[2:] == ["a poem", "title"]


def test_a_replay_can_start_from_a_task(store: Path) -> None:
    asked: list[str] = []
    flow = agent_flow("a draft", asked)
    first = vf.run(flow, store=store, topic="trains")
    changed = agent_flow("never asked", asked)

    title: Any = changed.tasks[1]
    for start in (title, "title"):
        again = vf.replay(changed, first.run_id, start=start, store=store)
        assert again.outputs == first.outputs
    with pytest.raises(ValueError, match="no task `nothing` to replay from"):
        vf.replay(flow, first.run_id, start="nothing", store=store)


def test_a_judge_is_not_asked_in_a_replay(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("JUDGE_KEY", "sk-test-key")
    asked: list[str] = []

    def ask(model: Any, prompt: str) -> Any:
        asked.append(prompt)
        return {"pass": len(asked) > 1, "reason": "too short"}, (90, 10)

    monkeypatch.setattr("vetflow._judge._ask_anthropic", ask)
    model = vf.anthropic("claude-haiku-4-5", api_key=vf.secret.env("JUDGE_KEY"))

    @vf.task(verify=[vf.judge("Is it good?", model)], on_reject=vf.repair(1))
    def text(feedback: vf.Feedback) -> str:
        return " ".join(["hello", *feedback])

    flow = vf.Flow("judged", [text])
    first = vf.run(flow, store=store)
    assert first.outputs == {"text": "hello judge: too short"}
    monkeypatch.delenv("JUDGE_KEY")

    again = vf.replay(flow, first.run_id, store=store)
    assert again.tasks == {"text": "verified"}
    assert again.outputs == first.outputs
    assert len(asked) == 2
