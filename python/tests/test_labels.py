"""Labels on data and the policies on where it may go."""

from pathlib import Path

import history
import pytest

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@vf.task(labels="pii")
def customers() -> list[str]:
    return ["Ana"]


def no_names(count: int) -> bool:
    return isinstance(count, int)


@vf.task(removes=["pii"], sends_to=[], verify=[vf.check(no_names)])
def count(customers: list[str]) -> int:
    return len(customers)


@vf.task(sends_to="openai")
def publish(count: int) -> str:
    return f"{count} customers"


@vf.task(sends_to=["files", "openai"])
def summary(customers: list[str]) -> str:
    return ", ".join(customers)


def refused(store: Path, tasks: list[vf.Task], *policies: vf.Policy) -> str:
    """Why the flow does not start."""
    flow = vf.Flow("crm", tasks, policies=policies)
    with pytest.raises(ValueError) as refusal:
        vf.run(flow, store=store)
    return str(refusal.value)


def test_a_flow_that_sends_labelled_data_where_it_is_denied_does_not_start(
    store: Path,
) -> None:
    for policy in [
        vf.deny("pii", to="openai"),
        vf.deny("pii", to=["anthropic", "openai"]),
        vf.deny("pii"),
    ]:
        why = refused(store, [customers, summary], policy)
        assert "task `summary` sends to `" in why
        assert "what it reads from `customers`, labelled `pii`" in why
    allowed = vf.Flow(
        "crm", [customers, summary], policies=[vf.deny("pii", to="anthropic")]
    )
    assert vf.run(allowed, store=store).ok


def test_a_checked_task_takes_the_label_away_and_the_history_tells(
    store: Path,
) -> None:
    flow = vf.Flow(
        "crm", [customers, count, publish], policies=[vf.deny("pii", to="openai")]
    )
    done = vf.run(flow, store=store)
    assert done.outputs["publish"] == "1 customers"
    shown = history.vetflow_json(store, "show", done.run_id)
    labels = {task["task"]: task["labels"] for task in shown["tasks"]}
    assert labels == {"customers": ["pii"], "count": [], "publish": []}
    steps = history.task(store, done.run_id, "count")["history"]
    assert [step["labels"] for step in steps] == [["pii"], ["pii"], ["pii"], []]


def test_a_task_has_to_say_where_it_sends_labelled_data(store: Path) -> None:
    @vf.task
    def forgotten(customers: list[str]) -> int:
        return len(customers)

    why = refused(store, [customers, forgotten], vf.deny("pii", to="openai"))
    assert "does not say with sends_to" in why

    @vf.task(depends_on=[customers])
    def later() -> int:
        return 1

    why = refused(store, [customers, later], vf.deny("pii", to="openai"))
    assert "does not say with sends_to" in why


@pytest.mark.parametrize(
    ("model", "destination"),
    [
        (vf.anthropic("claude"), "anthropic"),
        (vf.openai("gpt"), "openai"),
        (vf.openai("gpt", base_url="https://eu.api.openai.com/v1"), "openai"),
        (vf.openai("qwen", base_url="http://localhost:11434/v1"), "localhost"),
        (vf.openai("qwen", base_url="gpu-box"), "gpu-box"),
    ],
)
def test_a_judge_sends_the_output_to_its_model(
    store: Path, model: vf.JudgeModel, destination: str
) -> None:
    @vf.task(sends_to=[], verify=[vf.judge("Is it short?", model)])
    def note(customers: list[str]) -> str:
        return "Ana"

    why = refused(store, [customers, note], vf.deny("pii", to=destination))
    assert f"task `note` sends to `{destination}`" in why


def test_a_policy_holds_inside_a_flow_used_as_a_task(store: Path) -> None:
    inner = vf.Flow("report", [customers, summary])
    outer = [inner.as_task(output=summary)]
    assert "`report/summary`" in refused(store, outer, vf.deny("pii"))


def test_policies_are_made_with_deny() -> None:
    with pytest.raises(TypeError, match=r"policies takes vf\.deny"):
        vf.Flow("crm", [customers], policies=["pii"])  # type: ignore[list-item]
