"""A flow used as a task of another one."""

from dataclasses import dataclass
from pathlib import Path

import pytest
from history import failure_reason, vetflow_json

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@dataclass
class Sale:
    shop: str
    total: float


@vf.task
def clean(sales: list[Sale], least: float = 0) -> list[Sale]:
    return [sale for sale in sales if sale.total >= least]


@vf.task
def write(clean: list[Sale], title: str) -> str:
    return f"{title}: {len(clean)} sales"


report = vf.Flow("report", [clean, write])


@vf.task
def sales() -> list[Sale]:
    return [Sale("oslo", 5.0), Sale("oslo", 50.0)]


@vf.task
def send(report: str) -> str:
    return f"sent {report}"


def test_the_inner_flow_reads_from_the_outer_one_by_name(store: Path) -> None:
    flow = vf.Flow("weekly", [sales, report.as_task(output=write), send])
    done = vf.run(flow, store=store, title="Week 1", least=10)
    assert done.outputs["send"] == "sent Week 1: 1 sales"
    assert done.outputs["report/write"] == done.outputs["report"]
    # Without `least` it keeps its default.
    assert vf.run(flow, store=store, title="A").outputs["report"] == "A: 2 sales"
    with pytest.raises(TypeError, match="needs the run parameters title"):
        vf.run(flow, store=store)
    with pytest.raises(TypeError, match="no task that reads the run parameters most"):
        vf.run(flow, store=store, title="A", most=1)
    tasks = [task["task"] for task in vetflow_json(store, "show", done.run_id)["tasks"]]
    assert tasks == ["sales", "report", "report/clean", "report/write", "send"]


def test_the_same_flow_is_used_twice_with_other_params(store: Path) -> None:
    @vf.task
    def lima() -> list[Sale]:
        return [Sale("lima", 1.0)]

    def of(shop: vf.Task, name: str) -> vf.Task:
        return report.as_task(
            output="write", name=name, params={"sales": shop, "title": name.upper()}
        )

    # A name that is not one of Python is as good as any other.
    both = [of(sales, "report-oslo"), of(lima, "report-lima")]

    @vf.task(depends_on=both)
    def after() -> str:
        return "ok"

    done = vf.run(vf.Flow("shops", [sales, lima, *both, after]), store=store, least=2)
    assert done.outputs["report-oslo"] == "REPORT-OSLO: 2 sales"
    assert done.outputs["report-lima"] == "REPORT-LIMA: 0 sales"
    assert done.outputs["after"] == "ok"


def test_a_flow_goes_inside_a_flow_that_goes_inside_another(store: Path) -> None:
    @vf.task
    def shout(report: str) -> str:
        return report.upper()

    loud = vf.Flow("loud", [report.as_task(output=write), shout])
    flow = vf.Flow("weekly", [sales, loud.as_task(shout, params={"title": "all"})])
    done = vf.run(flow, store=store)
    assert done.outputs["loud"] == "ALL: 2 SALES"
    assert done.tasks["loud/report/clean"] == "done"


def test_types_are_compared_through_the_inner_flow(store: Path) -> None:
    @vf.task(name="sales")
    def names() -> list[str]: ...  # type: ignore[empty-body]

    @vf.task(name="send")
    def count(report: list[str]) -> None: ...

    def why(*tasks: vf.Task) -> str:
        with pytest.raises(ValueError) as err:
            vf.run(vf.Flow("weekly", tasks), store=store, title="A")
        return str(err.value)

    part = report.as_task(output=write)
    expected = "task `report` cannot read what `sales` gives it, which at `[]` is a"
    assert expected in why(names, part)
    middle = vf.Flow("middle", [part]).as_task(output="report")
    assert "task `middle` cannot read what `sales` gives it" in why(names, middle)
    assert "`report` gives it, which is a string" in why(sales, part, count)


def test_it_takes_conditions_like_a_task(store: Path) -> None:
    @vf.task
    def other() -> list[Sale]:
        raise ConnectionError("no answer")

    @vf.task
    def total(sales: list[Sale] | None, other: list[Sale] | None) -> str:
        return f"{len(sales or [])} and {other}"

    totals = vf.Flow("totals", [total])
    busy = totals.as_task(total, depends_on=vf.any_of(sales, other))
    done = vf.run(vf.Flow("weekly", [other, sales, busy]), store=store)
    assert done.outputs["totals"] == "2 and None"

    never = report.as_task(write, depends_on=vf.when(lambda sales: len(sales) > 9))
    done = vf.run(vf.Flow("weekly", [sales, never, send]), store=store, title="A")
    assert done.ok
    assert done.tasks["report/clean"] == done.tasks["send"] == "skipped"

    # What may be missing has to be expected inside too.
    strict = report.as_task(write, depends_on=vf.any_of(sales, other))
    with pytest.raises(ValueError, match="`report` cannot read what `sales` gives it"):
        vf.run(vf.Flow("weekly", [other, sales, strict]), store=store, title="A")


def test_a_failure_inside_names_the_task_that_failed(store: Path) -> None:
    @vf.task(name="write")
    def broken(clean: list[Sale]) -> str:
        raise OSError("disk full")

    inner = vf.Flow("report", [clean, broken])
    flow = vf.Flow("weekly", [sales, inner.as_task(broken), send])
    done = vf.run(flow, store=store)
    assert not done.ok
    assert done.tasks["send"] == "skipped"
    reason = failure_reason(store, done.run_id, "report")
    assert reason == "needs `report/write`, which is failed"
    reason = failure_reason(store, done.run_id, "report/write")
    assert reason == "OSError: disk full"


def test_what_cannot_work_is_refused_when_it_is_declared() -> None:
    with pytest.raises(TypeError, match="has no task send to give its output"):
        report.as_task(output=send)
    with pytest.raises(TypeError, match="no task that reads the run parameters tilte"):
        report.as_task(output=write, params={"tilte": "A"})
    with pytest.raises(ValueError, match="cannot store the parameters of report"):
        vf.Flow("f", [report.as_task(write, params={"least": float("nan")})])
    with pytest.raises(TypeError, match="reads sales, which is not a task of the same"):
        vf.Flow("f", [report.as_task(write, params={"title": sales})])
    part = report.as_task(output=write)
    with pytest.raises(TypeError, match="cannot be mapped"):
        part.map(over=sales)
    with pytest.raises(TypeError, match="report is a flow, run it with vf.run"):
        part()
