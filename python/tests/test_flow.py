"""End-to-end behaviour of the Python API against a real store file."""

import asyncio
import json
import re
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Annotated

import pydantic
import pytest
from history import failure_reason

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@vf.task
def extract(limit: int) -> list[int]:
    return list(range(limit))


@vf.task
def evens(extract: list[int]) -> list[int]:
    return [n for n in extract if n % 2 == 0]


@vf.task
def total(evens: list[int], extract: list[int]) -> dict[str, int]:
    return {"evens": sum(evens), "all": sum(extract)}


def test_passes_outputs_by_parameter_name_and_params_by_keyword(store: Path) -> None:
    flow = vf.Flow("numbers", [extract, evens, total])
    report = vf.run(flow, store=store, limit=5)
    assert report.ok
    assert report.outputs["total"] == {"evens": 6, "all": 10}
    assert report.tasks == {"extract": "done", "evens": "done", "total": "done"}


def test_a_task_is_still_a_plain_function() -> None:
    assert evens([1, 2, 3, 4]) == [2, 4]


@dataclass
class Row:
    name: str
    score: float


@vf.task
def rows() -> list[Row]:
    return [Row("ana", 7.5), Row("bo", 3.0)]


@vf.task
def best(rows: list[Row]) -> str:
    # The input arrives as JSON and is turned back into Row objects.
    return max(rows, key=lambda r: r.score).name


def test_type_hints_turn_json_back_into_objects(store: Path) -> None:
    report = vf.run(vf.Flow("rows", [rows, best]), store=store)
    assert report.outputs["rows"] == [
        {"name": "ana", "score": 7.5},
        {"name": "bo", "score": 3.0},
    ]
    assert report.outputs["best"] == "ana"


@vf.task
def explode() -> int:
    raise ValueError("bad row 7")


@vf.task
def after_explode(explode: int) -> int:
    return explode


def test_an_exception_fails_the_task_and_skips_what_depends_on_it(store: Path) -> None:
    report = vf.run(vf.Flow("boom", [explode, after_explode]), store=store)
    assert report.state == "failed"
    assert report.tasks == {"explode": "failed", "after_explode": "skipped"}
    assert failure_reason(store, report.run_id, "explode") == "ValueError: bad row 7"


@vf.task
def lies() -> int:
    return "not a number"  # type: ignore[return-value]


def test_an_output_that_breaks_its_type_hint_fails_the_task(store: Path) -> None:
    report = vf.run(vf.Flow("lies", [lies]), store=store)
    assert report.tasks == {"lies": "failed"}
    reason = failure_reason(store, report.run_id, "lies")
    assert reason.startswith("TypeError: output"), reason


def nested(levels: int) -> object:
    value: object = 1
    for _ in range(levels):
        value = [value]
    return value


@vf.task
def too_deep() -> object:
    return nested(200)


@vf.task
def count_rows(rows: object) -> int:
    return len(rows)  # type: ignore[arg-type]


def test_json_nested_deeper_than_the_store_reads_back_is_refused(store: Path) -> None:
    # Pydantic stops sooner on Windows, before the engine sees the value.
    too_nested = "recursion limit|serialization depth"
    report = vf.run(vf.Flow("deep", [too_deep]), store=store)
    assert report.tasks == {"too_deep": "failed"}
    assert re.search(too_nested, failure_reason(store, report.run_id, "too_deep"))
    with pytest.raises(ValueError, match=too_nested):
        vf.run(vf.Flow("deep", [count_rows]), store=store, rows=nested(200))


attempts: list[int] = []


@vf.task(retries=2)
def flaky() -> str:
    attempts.append(1)
    if len(attempts) < 3:
        raise ConnectionError("try again")
    return "ok"


def test_retries_until_the_task_succeeds(store: Path) -> None:
    attempts.clear()
    report = vf.run(vf.Flow("flaky", [flaky]), store=store)
    assert report.ok
    assert len(attempts) == 3


started: list[float] = []


@vf.task(retries=1, retry_delay=0.6)
def rate_limited() -> str:
    started.append(time.monotonic())
    if len(started) == 1:
        raise ConnectionError("429 Too Many Requests")
    return "ok"


def test_a_retry_waits_the_delay_the_task_asks_for(store: Path) -> None:
    started.clear()
    report = vf.run(vf.Flow("rate_limited", [rate_limited]), store=store)
    assert report.ok
    # The clock of Windows moves in steps of 16 ms.
    assert started[1] - started[0] >= 0.58


calls: list[int] = []


@vf.task(cache=True)
def expensive(n: int) -> int:
    calls.append(n)
    return n * n


def test_cache_reuses_an_output_until_the_params_or_the_version_change(
    store: Path,
) -> None:
    calls.clear()
    flow = vf.Flow("cached", [expensive])
    assert vf.run(flow, store=store, n=3).outputs["expensive"] == 9
    assert vf.run(flow, store=store, n=3).outputs["expensive"] == 9
    assert calls == [3]
    vf.run(flow, store=store, n=4)
    assert calls == [3, 4]
    bumped = vf.task(expensive.fn, cache=True, version="2")
    vf.run(vf.Flow("cached", [bumped]), store=store, n=3)
    assert calls == [3, 4, 3]


def test_run_parameters_that_would_be_lost_are_refused_before_the_run(
    store: Path,
) -> None:
    flow = vf.Flow("numbers", [extract, evens, total])
    with pytest.raises(TypeError, match="needs the run parameters limit.*extract"):
        vf.run(flow, store=store)
    with pytest.raises(TypeError, match="no task that reads the run parameters lim1t"):
        vf.run(flow, store=store, limit=5, lim1t=5)
    with pytest.raises(TypeError, match="tasks named evens"):
        vf.run(flow, store=store, limit=5, evens=[2])
    with pytest.raises(TypeError, match="no task that reads"):
        flow.schedule("0 * * * *", params={"limit": 5, "lim1t": 5})
    assert not store.exists()


def test_an_unknown_dependency_is_rejected(store: Path) -> None:
    lonely = vf.task(lambda: 1, name="lonely", depends_on=["nobody"])
    with pytest.raises(ValueError, match="unknown `nobody`"):
        vf.run(vf.Flow("lonely", [lonely]), store=store)


INTERRUPTED_FLOW = textwrap.dedent(
    """
    import sys, time
    import vetflow as vf

    @vf.task
    def first() -> int:
        return 41

    @vf.task
    def second(first: int) -> int:
        if sys.argv[2] == "stall":
            print("second started", flush=True)
            time.sleep(60)
        return first + 1

    flow = vf.Flow("interrupted", [first, second])
    """
)


@pytest.mark.skipif(sys.platform == "win32", reason="sends SIGINT")
def test_ctrl_c_leaves_the_run_ready_to_resume(tmp_path: Path, store: Path) -> None:
    script = tmp_path / "flow.py"
    script.write_text(INTERRUPTED_FLOW + "vf.run(flow, store=sys.argv[1])\n")
    child = subprocess.Popen(
        [sys.executable, str(script), str(store), "stall"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert child.stdout is not None
    assert child.stdout.readline().strip() == "second started"
    child.send_signal(signal.SIGINT)
    _, stderr = child.communicate(timeout=10)
    assert "KeyboardInterrupt" in stderr

    with closing(sqlite3.connect(store)) as conn:
        (run_id,) = conn.execute("SELECT id FROM runs").fetchone()
    resume = textwrap.dedent(
        f"""
        report = vf.resume(flow, {run_id!r}, store=sys.argv[1])
        print(json.dumps([report.state, report.outputs]))
        """
    )
    script.write_text(INTERRUPTED_FLOW + "import json\n" + resume)
    done = subprocess.run(
        [sys.executable, str(script), str(store), "quick"],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    assert json.loads(done.stdout) == ["succeeded", {"first": 41, "second": 42}]


def test_raise_for_failure_names_the_run_and_the_failed_tasks(store: Path) -> None:
    @vf.task
    def fine() -> int:
        return 1

    @vf.task
    def broken(fine: int) -> int:
        raise ValueError("no")

    @vf.task
    def after(broken: int) -> int:
        return broken

    good = vf.run(vf.Flow("good", [fine]), store=store)
    good.raise_for_failure()
    assert repr(good) == f"Report({good.run_id} succeeded, 1 done)"

    bad = vf.run(vf.Flow("bad", [fine, broken, after]), store=store)
    with pytest.raises(vf.RunFailed) as raised:
        bad.raise_for_failure()
    assert raised.value.report is bad
    assert str(raised.value) == (
        f"run {bad.run_id} failed at broken, see `vetflow show {bad.run_id}`"
    )
    assert repr(bad) == f"Report({bad.run_id} failed, 1 done, 1 failed, 1 skipped)"


def test_a_flow_prints_itself_as_a_mermaid_graph() -> None:
    @vf.task
    def total(evens: list[int]) -> int:
        return sum(evens)

    @vf.task(depends_on=["evens"])
    def clean_up() -> None: ...

    flow = vf.Flow("numbers", [extract, evens, total, clean_up])
    assert flow.to_mermaid() == (
        "graph TD\n"
        "    extract\n"
        "    evens\n"
        "    total\n"
        "    clean_up\n"
        "    extract --> evens\n"
        "    evens --> total\n"
        "    evens --> clean_up\n"
    )


def test_run_if_lets_cleanup_and_alerts_run_after_a_failure(store: Path) -> None:
    @vf.task
    def load() -> int:
        raise OSError("disk full")

    @vf.task(run_if="all_done")
    def cleanup(load: int | None, failures: vf.Failures) -> dict[str, str]:
        assert load is None
        assert isinstance(failures, vf.Failures)
        return dict(failures)

    @vf.task(depends_on=[load], run_if="any_failed")
    def alert(failures: vf.Failures) -> str:
        return ", ".join(failures)

    @vf.task(depends_on=[load])
    def publish() -> None: ...

    report = vf.run(vf.Flow("cleanup", [load, cleanup, alert, publish]), store=store)
    assert report.state == "failed"
    assert report.tasks["publish"] == "skipped"
    assert report.outputs["cleanup"] == {"load": "failed: OSError: disk full"}
    assert report.outputs["alert"] == "load"


def test_any_failed_is_skipped_when_everything_succeeds(store: Path) -> None:
    @vf.task
    def load() -> int:
        return 1

    @vf.task(depends_on=[load], run_if="any_failed")
    def alert(failures: vf.Failures) -> None: ...

    @vf.task(run_if="all_done")
    def cleanup(load: int | None, failures: vf.Failures) -> int | None:
        assert failures == {}
        return load

    report = vf.run(vf.Flow("fine", [load, alert, cleanup]), store=store)
    assert report.state == "succeeded"
    assert report.tasks["alert"] == "skipped"
    assert report.outputs["cleanup"] == 1


def test_run_if_rejects_unknown_rules() -> None:
    with pytest.raises(ValueError, match="run_if"):

        @vf.task(run_if="sometimes")  # type: ignore[arg-type]
        def nothing() -> None: ...


ABANDONED_BODY = textwrap.dedent(
    """
    import sys
    import time

    import vetflow as vf


    @vf.task(timeout=0.05)
    def forever() -> None:
        while True:
            time.sleep(0.01)


    print(vf.run(vf.Flow("forever", [forever]), store=sys.argv[1]).state)


    class SlowExit:
        # Keeps the interpreter shutting down while the body wakes up.
        def __del__(self) -> None:
            time.sleep(0.5)


    keep = SlowExit()
    """
)


def test_python_exits_cleanly_while_a_timed_out_body_still_runs(
    tmp_path: Path, store: Path
) -> None:
    script = tmp_path / "flow.py"
    script.write_text(ABANDONED_BODY)
    done = subprocess.run(
        [sys.executable, str(script), str(store)],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "failed"


@vf.task
def source() -> str:
    return "not a number"


@vf.task
def doubled(source: int, factor: int = 2) -> int:
    return source * factor


def test_an_input_that_breaks_its_type_hint_fails_the_task(store: Path) -> None:
    report = vf.run(vf.Flow("inputs", [source, doubled]), store=store)
    assert report.tasks == {"source": "done", "doubled": "failed"}
    reason = failure_reason(store, report.run_id, "doubled")
    assert reason.startswith("TypeError: input `source`"), reason


Positive = Annotated[int, pydantic.Field(gt=0)]


@pytest.mark.parametrize(
    ("amount", "states", "why"),
    [
        (0, ["failed", "skipped", "skipped"], "input `amount` Input should be greater"),
        (1, ["failed", "skipped", "skipped"], "output Input should be greater"),
        (2, ["done", "failed", "skipped"], "input `less` Input should be greater"),
        (3, ["done", "done", "failed"], "input `half` Input should be greater"),
        (4, ["done", "done", "done"], None),
    ],
)
def test_the_limits_in_annotated_are_checked(
    store: Path, amount: int, states: list[str], why: str | None
) -> None:
    @vf.task
    def less(amount: Positive) -> Positive:
        return amount - 1

    @vf.task
    def half(less: Annotated[int, pydantic.Field(gt=1)]) -> int:
        return less // 3

    def enough(half: Positive) -> bool:
        return True

    @vf.task(depends_on=vf.when(enough))
    def pay() -> None: ...

    report = vf.run(vf.Flow("pay", [less, half, pay]), store=store, amount=amount)
    names = ["less", "half", "pay"]
    assert [report.tasks[name] for name in names] == states
    if why is not None:
        failed = names[states.index("failed")]
        assert why in failure_reason(store, report.run_id, failed)


def test_a_note_in_annotated_does_not_hide_the_failures(store: Path) -> None:
    @vf.task(depends_on=lies, run_if="any_failed")
    def alert(failures: Annotated[vf.Failures, "what went wrong"]) -> list[str]:
        return list(failures)

    report = vf.run(vf.Flow("alert", [lies, alert]), store=store)
    assert report.outputs["alert"] == ["lies"]


@vf.task
def not_a_number() -> float:
    return float("nan")


@vf.task
def endless() -> object:
    return {"limit": float("inf")}


def test_nan_and_infinity_fail_the_task_instead_of_becoming_null(store: Path) -> None:
    report = vf.run(vf.Flow("nan", [not_a_number, endless]), store=store)
    assert report.tasks == {"not_a_number": "failed", "endless": "failed"}
    for task in report.tasks:
        reason = failure_reason(store, report.run_id, task)
        assert "NaN or infinity" in reason, reason
    with pytest.raises(ValueError, match="NaN or infinity"):
        vf.run(vf.Flow("nan", [extract]), store=store, limit=float("nan"))


@vf.task
def huge() -> int:
    return 2**64


@vf.task
def largest() -> list[int]:
    return [2**64 - 1, -(2**63)]


def test_integers_beyond_64_bits_fail_instead_of_becoming_floats(store: Path) -> None:
    report = vf.run(vf.Flow("ints", [huge, largest]), store=store)
    assert report.tasks == {"huge": "failed", "largest": "done"}
    assert report.outputs["largest"] == [2**64 - 1, -(2**63)]
    assert "beyond 64 bits" in failure_reason(store, report.run_id, "huge")


@pytest.mark.parametrize("max_parallel", [0, -1, 1.5])
def test_max_parallel_below_one_is_refused_when_the_flow_is_made(
    max_parallel: int,
) -> None:
    with pytest.raises(ValueError, match="max_parallel must be at least 1"):
        vf.Flow("f", [extract], max_parallel=max_parallel)


def test_a_run_parameter_may_have_any_name_but_the_one_of_the_store(
    store: Path,
) -> None:
    @vf.task
    def greet(flow: str, self: str) -> str:
        return f"{flow} {self}"

    report = vf.run(vf.Flow("names", [greet]), store=store, flow="a", self="b")
    assert report.outputs["greet"] == "a b"

    @vf.task
    def sales(store: str) -> str:
        return store

    with pytest.raises(TypeError, match="cannot be called `store`"):
        vf.Flow("shops", [sales])


def test_the_times_of_a_task_are_seconds_or_a_timedelta(store: Path) -> None:
    @vf.task(
        retries=1,
        retry_delay=timedelta(milliseconds=10),
        timeout=timedelta(milliseconds=200),
    )
    async def hang() -> None:
        await asyncio.sleep(60)

    report = vf.run(vf.Flow("slow", [hang]), store=store)
    assert failure_reason(store, report.run_id, "hang") == "timed out after 200ms"
    with pytest.raises(ValueError, match="late: timeout must be 0 or more"):
        vf.Task(lambda: 1, name="late", timeout=timedelta(seconds=-1))
    with pytest.raises(ValueError, match="late: retry_delay must be 0 or more"):
        vf.shell("late", "true", retry_delay=-1)


def test_a_fatal_error_leaves_the_retries_unused(store: Path) -> None:
    class NoSuchModel(vf.Fatal):
        pass

    @vf.task(retries=5, retry_delay=3600)
    def ask() -> str:
        raise NoSuchModel("gpt-0")

    @vf.task(retries=5, retry_delay=3600)
    async def ask_async() -> str:
        raise vf.Fatal("bad key")

    report = vf.run(vf.Flow("ask", [ask, ask_async]), store=store)
    assert report.tasks == {"ask": "failed", "ask_async": "failed"}
    assert "NoSuchModel: gpt-0" in failure_reason(store, report.run_id, "ask")


def test_a_store_that_cannot_be_used_has_its_own_error(
    store: Path, tmp_path: Path
) -> None:
    flow = vf.Flow("one", [largest])
    store.write_text("this is not a database, however long it is" * 40)
    with pytest.raises(vf.StoreError):
        vf.run(flow, store=store)
    with pytest.raises(vf.StoreError):
        vf.run(flow, store=tmp_path / "no" / "such" / "folder" / "x.db")
    with pytest.raises(LookupError):
        vf.resume(flow, "01M9QQ7600WE62G7YGN0552WNR", store=tmp_path / "new.db")


def test_a_run_that_another_process_executes_has_its_own_error(store: Path) -> None:
    @vf.task
    def resumes_itself(ctx: vf.Context) -> str:
        try:
            vf.resume(vf.Flow("busy", [resumes_itself]), ctx.run_id, store=store)
        except vf.RunBusy as err:
            return str(err)
        return "it was not busy"

    report = vf.run(vf.Flow("busy", [resumes_itself]), store=store)
    assert "is being executed by another process" in report.outputs["resumes_itself"]
