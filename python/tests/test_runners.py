"""Tasks whose work a program or a WebAssembly component does."""

import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pydantic
import pytest
from history import failure_reason, vetflow_json

import vetflow as vf

SOURCE = Path(__file__).parents[2] / "crates/vetflow-core/tests/fixtures/component.rs"
CLIENT = Path(__file__).parents[2] / "examples/protocol/client.py"
PATH = {"PATH": os.defpath}

on_unix = pytest.mark.skipif(sys.platform == "win32", reason="programs need Unix")


class Total(pydantic.BaseModel):
    city: str
    amount: int


def script(tmp_path: Path, text: str) -> str:
    """A program in Python, which knows nothing about vetflow."""
    path = tmp_path / "program.py"
    path.write_text("import json, os, sys\ngiven = json.load(sys.stdin)\n" + text)
    return str(path)


@on_unix
def test_a_program_speaks_the_protocol_by_itself(tmp_path: Path) -> None:
    text = "words " * 40_000

    @vf.task(
        runner=vf.process(sys.executable, str(CLIENT), channel=True),
        retries=1,
        retry_delay=0,
    )
    def summary(text: str, fail_once: bool) -> str: ...

    # Longer than a frame in both directions.
    flow = vf.Flow("protocol", [vf.task(lambda: text, name="text"), summary])
    store = tmp_path / "runs.db"
    report = vf.run(flow, store=store, fail_once=True)
    assert report.outputs["summary"] == f"a summary of {text!r}"
    shown = vetflow_json(store, "task", f"{report.run_id}/summary")
    assert "it fails after the call" in str(shown)
    logs = vetflow_json(store, "logs", f"{report.run_id}/summary")
    assert str(logs).count("asking the model") == 1


@on_unix
def test_a_program_does_the_work_of_a_task(tmp_path: Path) -> None:
    program = script(
        tmp_path,
        "print('adding', file=sys.stderr)\n"
        "assert given['secrets'] == {'key': 'hunter2-hunter2'}\n"
        "assert os.environ['GIVEN'] == 'yes' and 'HOME' not in os.environ\n"
        "rows = given['inputs']['rows']\n"
        "print(json.dumps({'city': given['params']['city'], 'amount': sum(rows),\n"
        "                  'extra': 1}))\n",
    )
    key = tmp_path / "key"
    key.write_text("hunter2-hunter2")

    @vf.task
    def rows() -> list[int]:
        return [1, 2, 3]

    @vf.task(
        runner=vf.process(sys.executable, program, env={"GIVEN": "yes"}),
        secrets={"key": vf.secret.file(key)},
        cache=True,
    )
    def total(rows: list[int], city: str, key: vf.Secret) -> Total: ...

    @vf.task
    def report(total: Total) -> str:
        return f"{total.city} {total.amount}"

    flow = vf.Flow("sales", [rows, total, report], project="runners-test")
    store = tmp_path / "runs.db"
    first = vf.run(flow, store=store, city="Lugo")
    # In the shape of the return hint, so without what it does not have.
    assert first.outputs["total"] == {"city": "Lugo", "amount": 6}
    assert first.outputs["report"] == "Lugo 6"
    lines = vetflow_json(store, "logs", f"{first.run_id}/total")
    assert "adding" in str(lines)
    again = vf.run(flow, store=store, city="Lugo")
    [cached] = [
        t["cached"]
        for t in vetflow_json(store, "show", again.run_id)["tasks"]
        if t["task"] == "total"
    ]
    assert cached


@on_unix
def test_an_output_that_breaks_the_hint_fails_or_goes_back(tmp_path: Path) -> None:
    @vf.task(runner=vf.process(sys.executable, script(tmp_path, "print('[1]')")))
    def wrong() -> Total: ...

    @vf.task(
        runner=vf.process(sys.executable, script(tmp_path, "print('[1]')")),
        verify=[vf.schema()],
    )
    def rejected() -> Total: ...

    store = tmp_path / "runs.db"
    flow = vf.Flow("sales", [wrong, rejected], project="runners-test")
    report = vf.run(flow, store=store)
    assert report.state == "failed"
    assert "output" in failure_reason(store, report.run_id, "wrong")
    verdicts = vetflow_json(store, "show", report.run_id)["verdicts"]
    assert [(v["task"], v["passed"]) for v in verdicts] == [("rejected", False)]


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux limits programs")
def test_a_program_reaches_only_what_it_is_allowed(tmp_path: Path) -> None:
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "file").write_text("in")
    (tmp_path / "secret").write_text("private")
    program = script(
        tmp_path / "in",
        "def read(path):\n"
        "    try: return open(path).read()\n"
        "    except OSError: return None\n"
        "print(json.dumps([read(path) for path in sys.argv[1:]]))",
    )
    paths = [str(tmp_path / "in" / "file"), str(tmp_path / "secret")]

    @vf.task(
        runner=vf.process(
            sys.executable, program, *paths, allow=vf.allow(read=[tmp_path / "in"])
        )
    )
    def look() -> list[str | None]: ...

    flow = vf.Flow("look", [look], project="runners-test")
    report = vf.run(flow, store=tmp_path / "runs.db")
    assert report.outputs["look"] == ["in", None]


@pytest.fixture(scope="session")
def component(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The component that the tests in Rust use, built with rustc."""
    rustc = shutil.which("rustc")
    target = "wasm32-wasip2"
    if rustc is None or not SOURCE.exists():
        pytest.skip("needs rustc and the repository to build the component")
    installed = subprocess.run(
        [rustc, "--print=target-libdir", f"--target={target}"],
        capture_output=True,
        text=True,
    )
    if not Path(installed.stdout.strip() or "-").is_dir():
        pytest.skip(f"needs rustup target add {target}")
    built = tmp_path_factory.mktemp("component") / "component.wasm"
    options = ["--edition=2024", f"--target={target}", "-O", "-o", str(built)]
    subprocess.run([rustc, *options, str(SOURCE)], check=True)
    return built


def test_a_component_reaches_nothing_unless_it_is_allowed(
    tmp_path: Path, component: Path
) -> None:
    folder = tmp_path / "data"
    folder.mkdir()
    (folder / "file").write_text("x")

    def files(**options: Any) -> vf.Task:
        name = "allowed" if options else "denied"

        @vf.task(
            name=name,
            runner=vf.wasm(component, "files", str(folder / "file"), **options),
        )
        def look() -> list[tuple[bool, bool]]: ...

        return look

    @vf.task(runner=vf.wasm(component, "echo"))
    def echo(city: str) -> dict[str, Any]: ...

    tasks = [files(), files(allow=vf.allow(read=[folder])), echo]
    flow = vf.Flow("component", tasks, project="runners-test")
    report = vf.run(flow, store=tmp_path / "runs.db", city="Lugo")
    assert report.outputs["denied"] == [[False, False]]
    assert report.outputs["allowed"] == [[True, False]]
    assert report.outputs["echo"]["params"] == {"city": "Lugo"}


def test_what_the_runner_is_goes_into_the_version(tmp_path: Path) -> None:
    file = tmp_path / "agent.wasm"
    file.write_bytes(b"one")

    def version(runner: Any) -> str:
        @vf.task(runner=runner)
        def body() -> None: ...

        return body.version

    versions = [
        version(vf.wasm(file)),
        version(vf.wasm(file, "arg")),
        version(vf.wasm(file, max_memory=1)),
        version(vf.process("node", "a.js")),
        version(vf.process("node", "b.js")),
        version(vf.process("node", "a.js", env=PATH)),
        version(vf.process("node", "a.js", folder="/srv")),
        version(vf.process("node", "a.js", allow=vf.allow(network=True))),
    ]
    file.write_bytes(b"two")
    versions.append(version(vf.wasm(file)))
    assert len(set(versions)) == len(versions)
    assert version(vf.process("node", "a.js")) == versions[3]


def test_a_runner_that_makes_no_sense_is_refused(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match=r"runner takes vf.process\(...\)"):
        vf.task(runner="node")(lambda: None)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r"allow takes vf.allow\(...\)"):
        vf.process("node", allow=["data"])  # type: ignore[arg-type]
    with pytest.raises(TypeError, match=r"read takes a list, such as \['data'\]"):
        vf.allow(read="data")
    with pytest.raises(TypeError, match="secrets go in the secrets of the task"):
        vf.process("node", env={"KEY": vf.secret.env("KEY")})  # type: ignore[dict-item]
    with pytest.raises(FileNotFoundError):
        vf.wasm(tmp_path / "missing.wasm")
    with pytest.raises(ValueError, match="max_memory"):
        vf.wasm(tmp_path / "missing.wasm", max_memory=0)

    @vf.task(runner=vf.process("node"))
    def body(ctx: vf.Context) -> None: ...

    with pytest.raises(TypeError, match="cannot receive vf.Context"):
        vf.Flow("f", [body])
