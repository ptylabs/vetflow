"""``vf.approve`` and ``vf.escalate``: outputs that wait for a person, who
decides with ``vetflow approve`` or ``vetflow reject``."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import vetflow as vf


def decide(store: Path, *args: str) -> None:
    subprocess.run(
        [sys.executable, "-m", "vetflow", "--store", str(store), *args],
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, "USER": "tester"},
    )


@vf.task(verify=[vf.approve(by="editors")], on_reject=vf.repair(1))
def draft(feedback: vf.Feedback) -> list[str]:
    return list(feedback)


@vf.task
def publish(draft: list[str]) -> str:
    return f"published after {len(draft)} rejections"


def test_a_run_waits_for_a_person_and_repairs_with_their_reason(
    tmp_path: Path,
) -> None:
    store = tmp_path / "runs.db"
    flow = vf.Flow("review", [draft, publish])

    first = vf.run(flow, store=store)
    assert first.state == "waiting"
    assert first.tasks == {"draft": "waiting", "publish": "pending"}
    assert "1 waiting" in repr(first)
    with pytest.raises(vf.RunFailed, match="decide on draft with `vetflow approve`"):
        first.raise_for_failure()

    decide(store, "reject", f"{first.run_id}/draft", "--reason", "too long")
    second = vf.resume(flow, first.run_id, store=store)
    assert second.state == "waiting"
    assert second.outputs["draft"] == ["user:tester: too long"]

    decide(store, "approve", f"{first.run_id}/draft")
    last = vf.resume(flow, first.run_id, store=store)
    assert last.ok
    assert last.tasks["draft"] == "verified"
    assert last.outputs["publish"] == "published after 1 rejections"


def test_escalate_hands_a_rejection_to_a_person(tmp_path: Path) -> None:
    store = tmp_path / "runs.db"

    @vf.task(verify=[vf.check(lambda n: n > 5, "too small")], on_reject=vf.escalate())
    def count() -> int:
        return 3

    flow = vf.Flow("escalated", [count])
    report = vf.run(flow, store=store)
    assert report.tasks["count"] == "waiting"
    decide(store, "approve", f"{report.run_id}/count")
    assert vf.resume(flow, report.run_id, store=store).tasks["count"] == "verified"


def test_approve_is_declared_once_and_names_someone() -> None:
    with pytest.raises(ValueError, match="by must name who approves"):
        vf.approve(by="")

    def body() -> int:
        return 1

    with pytest.raises(TypeError, match="one vf.approve at most"):
        vf.Task(body, verify=[vf.approve(by="a"), vf.approve(by="b")])


def vetflow_cli(store: str, *args: str) -> str:
    return subprocess.run(
        [sys.executable, "-m", "vetflow", "--store", store, *args],
        capture_output=True,
        text=True,
        check=True,
        env={**os.environ, "USER": "tester"},
    ).stdout


@vf.task
def pause_own_run(where: str) -> None:
    newest = json.loads(vetflow_cli(where, "runs", "--json", "--limit", "1"))
    vetflow_cli(where, "pause", newest[0]["id"])


@vf.task
def after_the_pause(pause_own_run: None) -> str:
    return "went on"


def test_a_paused_run_gives_the_process_back_until_it_is_resumed(
    tmp_path: Path,
) -> None:
    store = tmp_path / "runs.db"
    flow = vf.Flow("paused", [pause_own_run, after_the_pause])

    paused = vf.run(flow, store=store, where=str(store))
    assert paused.state == "paused"
    assert paused.tasks == {"pause_own_run": "done", "after_the_pause": "pending"}
    with pytest.raises(vf.RunFailed, match="paused until someone runs `vetflow"):
        paused.raise_for_failure()

    vetflow_cli(str(store), "resume", paused.run_id)
    done = vf.resume(flow, paused.run_id, store=store)
    assert done.ok
    assert done.outputs["after_the_pause"] == "went on"
