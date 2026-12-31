import threading
import time
from datetime import timedelta
from pathlib import Path

import history
import pydantic
import pytest
from history import failure_reason

import vetflow as vf


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


def verdicts(store: Path, run_id: str) -> list[tuple[str, int, str, int, str | None]]:
    return [
        (v["task"], v["attempt"], v["verifier"], int(v["passed"]), v["feedback"])
        for v in history.verdicts(store, run_id)
    ]


class Summary(pydantic.BaseModel):
    text: str


def short(summary: Summary) -> bool:
    return len(summary.text.split()) <= 3


@vf.task(verify=[vf.check(short, "more than 3 words")])
def summary() -> Summary:
    return Summary(text="a short one")


def test_a_check_receives_the_typed_output_and_the_task_ends_verified(
    store: Path,
) -> None:
    report = vf.run(vf.Flow("checked", [summary]), store=store)
    assert report.tasks == {"summary": "verified"}
    assert report.ok
    assert verdicts(store, report.run_id) == [("summary", 1, "short", 1, None)]


@vf.task(
    verify=[vf.check(lambda s: len(s.split()) <= 3, "more than 3 words")],
    on_reject=vf.repair(2),
)
def draft(feedback: vf.Feedback) -> str:
    # Gets shorter with each rejection it hears about.
    return " ".join(["word"] * (6 - 2 * len(feedback)))


def test_repair_runs_the_task_again_with_the_feedback(store: Path) -> None:
    report = vf.run(vf.Flow("repair", [draft]), store=store)
    assert report.tasks == {"draft": "verified"}
    assert report.outputs["draft"] == "word word"
    assert verdicts(store, report.run_id) == [
        ("draft", 1, "check", 0, "more than 3 words"),
        ("draft", 2, "check", 0, "more than 3 words"),
        ("draft", 3, "check", 1, None),
    ]


@vf.task(verify=[vf.check(lambda n: n > 10, "too small")], on_reject=vf.retry(1))
def small() -> int:
    return 1


def test_a_task_fails_once_its_rejections_run_out(store: Path) -> None:
    report = vf.run(vf.Flow("retry", [small]), store=store)
    assert report.tasks == {"small": "failed"}
    assert len(verdicts(store, report.run_id)) == 2
    reason = failure_reason(store, report.run_id, "small")
    assert reason == "rejected by `check`: too small", reason


@vf.task(verify=[vf.check(lambda n: False, "never")], on_reject=vf.abort())
def doomed() -> int:
    return 1


@vf.task
def slow() -> int:
    time.sleep(5)
    return 1


def test_abort_fails_the_run_at_the_first_rejection(store: Path) -> None:
    started = time.monotonic()
    report = vf.run(vf.Flow("abort", [doomed, slow]), store=store)
    assert report.state == "failed"
    assert report.tasks["doomed"] == "failed"
    assert report.tasks["slow"] == "cancelled"
    assert time.monotonic() - started < 4


@vf.task(verify=[vf.check(lambda n: n, name="truthy")])  # type: ignore[arg-type, return-value]
def one() -> int:
    return 1


def broken(n: int) -> bool:
    raise RuntimeError("the check itself broke")


@vf.task(verify=[vf.check(broken)])
def two() -> int:
    return 2


def test_a_check_that_breaks_fails_the_attempt_like_an_error(store: Path) -> None:
    report = vf.run(vf.Flow("broken", [one, two]), store=store)
    assert report.tasks == {"one": "failed", "two": "failed"}
    assert "returned int, not True or False" in failure_reason(
        store, report.run_id, "one"
    )
    assert "the check itself broke" in failure_reason(store, report.run_id, "two")
    assert verdicts(store, report.run_id) == []


def test_a_check_that_never_ends_is_an_error_and_not_a_wait_for_ever(
    store: Path,
) -> None:
    over = threading.Event()

    def stuck(_: object) -> bool:
        return over.wait(60)

    @vf.task(verify=[vf.check(stuck, timeout=timedelta(milliseconds=100))])
    def one() -> int:
        return 1

    report = vf.run(vf.Flow("stuck", [one]), store=store)
    over.set()
    assert report.tasks == {"one": "failed"}
    reason = failure_reason(store, report.run_id, "one")
    assert "verifier `stuck`: timed out after 100ms" in reason
    with pytest.raises(ValueError, match="timeout must be 0 or more"):
        vf.check(stuck, timeout=-1)


def test_bad_verifiers_and_policies_are_refused_when_declared(store: Path) -> None:
    with pytest.raises(TypeError, match="verify takes verifiers"):
        vf.task(verify=[lambda n: True])(lambda: 1)  # type: ignore[list-item]
    with pytest.raises(TypeError, match="on_reject takes"):
        vf.task(on_reject=2)(lambda: 1)  # type: ignore[arg-type]
    for times in (-1, 1.5, True):
        with pytest.raises(ValueError, match="at least 0"):
            vf.retry(times)  # type: ignore[arg-type]
    twice = vf.task(name="twice", verify=[vf.check(short), vf.check(short)])(
        lambda: Summary(text="x")
    )
    with pytest.raises(ValueError, match="two verifiers named `short`"):
        vf.run(vf.Flow("twice", [twice]), store=store)


def test_changing_a_check_changes_the_cache_version() -> None:
    def body() -> int:
        return 1

    plain = vf.Task(body)
    above = vf.Task(body, verify=[vf.check(lambda n: n > 0)])
    below = vf.Task(body, verify=[vf.check(lambda n: n < 0)])
    assert len({plain.version, above.version, below.version}) == 3


@vf.task(verify=[vf.schema()], on_reject=vf.repair(1))
def shaped(feedback: vf.Feedback) -> Summary:
    # Forgets the field until a rejection says which one.
    return Summary(text="fixed") if feedback else {"words": 2}  # type: ignore[return-value]


def test_a_builtin_can_be_a_check(store: Path) -> None:
    @vf.task(verify=[vf.check(bool)])
    def text() -> str:
        return ""

    report = vf.run(vf.Flow("f", [text]), store=store)
    assert report.tasks["text"] == "failed"
    assert vf.check(bool).key != vf.check(callable).key


def test_schema_turns_a_broken_return_hint_into_a_rejection(store: Path) -> None:
    report = vf.run(vf.Flow("schema", [shaped]), store=store)
    assert report.tasks == {"shaped": "verified"}
    assert report.outputs["shaped"] == {"text": "fixed"}
    assert verdicts(store, report.run_id) == [
        ("shaped", 1, "schema", 0, "at text: Field required"),
        ("shaped", 2, "schema", 1, None),
    ]


@vf.task(verify=[vf.schema(list[int])])
def untyped() -> object:
    return [1, "two", "three"]


@vf.task(verify=[vf.schema()])
def unhinted():  # type: ignore[no-untyped-def]
    return 1


def test_schema_with_its_own_type_lists_every_mismatch(store: Path) -> None:
    report = vf.run(vf.Flow("own", [untyped, unhinted]), store=store)
    assert report.tasks == {"untyped": "failed", "unhinted": "failed"}
    reason = failure_reason(store, report.run_id, "untyped")
    assert reason == (
        "rejected by `schema`: at 1: Input should be a valid integer,"
        " unable to parse string as an integer\n"
        "at 2: Input should be a valid integer,"
        " unable to parse string as an integer"
    ), reason
    assert "needs a type or a task with a return hint" in failure_reason(
        store, report.run_id, "unhinted"
    )


def test_schema_has_to_come_first() -> None:
    with pytest.raises(TypeError, match="has to come first"):
        vf.task(verify=[vf.check(short), vf.schema()])(lambda: 1)
