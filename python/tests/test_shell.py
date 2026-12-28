"""Tasks that run a command of the shell. Those not marked run on Windows too."""

import sys
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from history import failure_reason, logs

import vetflow as vf

SHELL = {
    "win32": "cmd on windows",
    "darwin": "sh on macos",
    "linux": "sh on linux",
}[sys.platform]

in_sh = pytest.mark.skipif(sys.platform == "win32", reason="the command is for sh")


def variable(name: str) -> str:
    """How a command of this system writes a variable."""
    return f"%{name}%" if sys.platform == "win32" else f'"${name}"'


def test_what_a_command_prints_is_its_output(tmp_path: Path) -> None:
    said = vf.shell("said", f"echo hello {variable('name')}", reads=["name"])

    @vf.task
    def shout(said: str) -> str:
        return said.upper()

    store = tmp_path / "runs.db"
    report = vf.run(vf.Flow("f", [said, shout]), store=store, name="Ana")
    assert report.outputs == {"said": "hello Ana", "shout": "HELLO ANA"}
    began, command, *printed = [
        str(entry["line"]) for entry in logs(store, f"{report.run_id}/said")
    ]
    assert began.startswith(SHELL) and began.endswith(str(Path.cwd()))
    assert command == f"$ echo hello {variable('name')}"
    assert printed == ["hello Ana"]


def test_a_command_that_fails_fails_its_task(tmp_path: Path) -> None:
    store = tmp_path / "runs.db"
    flow = vf.Flow("f", [vf.shell("load", "echo no such table>&2&& exit 3")])
    report = vf.run(flow, store=store)
    assert not report.ok
    assert failure_reason(store, report.run_id, "load") == (
        f"the command ended with exit status 3 in {SHELL}: no such table"
    )


def test_a_program_that_is_not_there_is_named(tmp_path: Path) -> None:
    store = tmp_path / "runs.db"
    flow = vf.Flow("f", [vf.shell("find", "no-such-program here")])
    reason = failure_reason(store, vf.run(flow, store=store).run_id, "find")
    assert SHELL in reason and "no-such-program" in reason


def test_the_system_is_part_of_the_version(monkeypatch: pytest.MonkeyPatch) -> None:
    here = vf.shell("t", "ls").version
    monkeypatch.setattr(sys, "platform", "another")
    assert vf.shell("t", "ls").version != here


@in_sh
def test_a_command_reads_tasks_and_params(tmp_path: Path) -> None:
    @vf.task
    def rows() -> list[dict[str, int]]:
        return [{"a": 1}]

    show = vf.shell(
        "show",
        'echo "$rows $day ${nothing-unset} $GIVEN"; pwd',
        reads=[rows, "day", "nothing"],
        env={"GIVEN": "yes", "nothing": "something"},
        folder=tmp_path,
    )
    flow = vf.Flow("f", [rows, show])
    day = date(2026, 12, 27)
    report = vf.run(flow, store=tmp_path / "runs.db", day=day, nothing=None)
    printed = f'[{{"a":1}}] 2026-12-27 unset yes\n{tmp_path.resolve()}'
    assert report.outputs["show"] == printed


@in_sh
def test_a_command_runs_once_per_element(tmp_path: Path) -> None:
    @vf.task
    def names() -> list[str]:
        return ["one two", "$(three)"]

    size = vf.shell("size", 'printf %s "$name" | wc -c', reads=["name"]).map(names)
    report = vf.run(vf.Flow("f", [names, size]), store=tmp_path / "runs.db")
    assert [text.strip() for text in report.outputs["size"]] == ["7", "8"]


def test_the_command_and_its_checks_are_part_of_the_version() -> None:
    def same(**options: Any) -> str:
        return vf.shell("t", "true", **options).version

    not_empty = vf.check(lambda output: bool(output), name="not_empty")
    versions = [
        same(),
        vf.shell("t", "false").version,
        same(reads=["day"]),
        same(env={"A": "b"}),
        same(folder="data"),
        same(verify=[not_empty]),
        same(version="2"),
    ]
    assert len(set(versions)) == len(versions)
    assert same() == versions[0]


def test_what_cannot_work_is_refused_at_once(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="'max-rows' cannot be the name of a variable"):
        vf.shell("t", "true", reads=["max-rows"])
    with pytest.raises(TypeError, match="the command is one text"):
        vf.shell("t", ["ls", "-l"])  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="env takes text"):
        vf.shell("t", "true", env={"KEY": vf.secret.env("KEY")})  # type: ignore[dict-item]
    listing = vf.shell("t", "true", reads=["day"])
    with pytest.raises(TypeError, match="cannot be called"):
        listing(day=1)
    with pytest.raises(TypeError, match="day"):
        vf.run(vf.Flow("f", [listing]), store=tmp_path / "runs.db")


def test_the_type_of_the_output_is_known_before_the_run(tmp_path: Path) -> None:
    @vf.task
    def total(count: list[int]) -> int:
        return sum(count)

    flow = vf.Flow("f", [vf.shell("count", "echo 3"), total])
    with pytest.raises(ValueError, match="count"):
        vf.run(flow, store=tmp_path / "runs.db")
