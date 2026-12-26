"""Tasks that wait for an event."""

from datetime import timedelta
from pathlib import Path

import pytest
from history import reasons, task

import vetflow as vf


@vf.task
def charge(order: int) -> str:
    return f"charge-{order}"


@vf.task
def ship(paid: int) -> str:
    return f"shipped for {paid}"


def order(paid: vf.Task) -> vf.Flow:
    return vf.Flow("order", [charge, paid, ship], project="wait-test")


def test_a_run_goes_on_with_the_event_about_the_output_of_a_task(
    tmp_path: Path,
) -> None:
    store = tmp_path / "runs.db"
    flow = order(vf.wait_for("payment", key=charge, name="paid"))
    report = vf.run(flow, order=7, store=store)
    assert (report.state, report.tasks["paid"]) == ("waiting", "waiting")

    def pay(key: str, amount: int) -> None:
        vf.send_event("payment", amount, key=key, project="wait-test", store=store)

    pay("charge-8", 1)
    assert vf.resume(flow, report.run_id, store=store).state == "waiting"
    pay("charge-7", 80)
    report = vf.resume(flow, report.run_id, store=store)
    assert report.state == "succeeded"
    assert task(store, report.run_id, "ship")["output"] == "shipped for 80"


def test_the_key_can_be_a_run_parameter_and_the_wait_has_a_limit(
    tmp_path: Path,
) -> None:
    store = tmp_path / "runs.db"
    flow = order(vf.wait_for("payment", key="order", name="paid", timeout=timedelta(0)))
    with pytest.raises(TypeError, match="order"):
        vf.run(flow, store=store)
    report = vf.run(flow, order=7, store=store)
    while report.state == "waiting":
        report = vf.resume(flow, report.run_id, store=store)
    assert report.state == "failed"
    assert reasons(store, report.run_id, "paid")[-1] == (
        "the event `payment` did not come in time"
    )


def test_a_rejected_event_leaves_the_task_waiting_for_the_next(tmp_path: Path) -> None:
    @vf.check
    def in_full(output: int) -> bool:
        return output == 80

    store = tmp_path / "runs.db"
    paid = vf.wait_for("payment", verify=[in_full], on_reject=vf.retry(3))
    flow = vf.Flow("order", [paid], project="wait-test")
    report = vf.run(flow, store=store)
    for amount in (10, 80):
        vf.send_event("payment", amount, project="wait-test", store=store)
    report = vf.resume(flow, report.run_id, store=store)
    assert report.tasks == {"payment": "verified"}


def test_what_an_event_cannot_do_is_refused() -> None:
    paid = vf.wait_for("payment")
    with pytest.raises(TypeError, match="cannot be mapped"):
        paid.map(charge)
    with pytest.raises(TypeError, match="cannot be called"):
        paid()
    with pytest.raises(ValueError, match="timeout must be 0 or more"):
        vf.wait_for("payment", timeout=-1)
