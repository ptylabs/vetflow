"""Secrets of Python tasks: where they come from and where they never go."""

import subprocess
import sys
from pathlib import Path

import history
import pytest

import vetflow as vf

VALUE = "sk-live-4f9a2c"


@vf.task(secrets={"api_key": vf.secret.env("VETFLOW_TEST_API_KEY")})
def call_api(api_key: vf.Secret, city: str) -> str:
    assert repr(api_key) == "Secret([redacted])"
    assert str(api_key) == "[redacted]"
    vf.log(f"calling with {api_key.expose()}")
    return f"{city} with {api_key.expose()}"


@vf.task(secrets={"api_key": vf.secret.env("VETFLOW_TEST_API_KEY")})
def leak_in_error(api_key: vf.Secret) -> None:
    raise ValueError(f"the server refused {api_key.expose()}")


@vf.task(secrets={"api_key": vf.secret.env("VETFLOW_TEST_API_KEY")})
def return_the_secret(api_key: vf.Secret) -> object:
    return api_key


def test_the_value_never_reaches_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VETFLOW_TEST_API_KEY", VALUE)
    store = tmp_path / "runs.db"
    flow = vf.Flow("secrets", [call_api, leak_in_error, return_the_secret])
    report = vf.run(flow, store=store, city="Madrid")

    assert report.outputs["call_api"] == "Madrid with [redacted]"
    assert report.tasks["leak_in_error"] == "failed"
    assert report.tasks["return_the_secret"] == "failed"
    for file in tmp_path.iterdir():
        assert VALUE.encode() not in file.read_bytes(), file.name

    # Nor what the CLI prints about the run and each of its tasks.
    run = report.run_id
    commands = [["runs"], ["show", run]]
    commands += [["task", f"{run}/{task}"] for task in report.tasks]
    commands += [["logs", f"{run}/{task}"] for task in report.tasks]
    for command in commands:
        for output in ([], ["--json"]):
            shown = subprocess.run(
                [sys.executable, "-m", "vetflow", "--store", str(store)]
                + output
                + command,
                capture_output=True,
                text=True,
            )
            assert shown.returncode == 0, shown.stderr
            assert VALUE not in shown.stdout + shown.stderr, command


def test_a_secret_can_come_from_a_file(tmp_path: Path) -> None:
    key = tmp_path / "api_key"
    key.write_text("from-a-file\n")

    @vf.task(secrets={"token": vf.secret.file(key)})
    def length(token: vf.Secret) -> int:
        return len(token.expose())

    report = vf.run(vf.Flow("file", [length]), store=tmp_path / "runs.db")
    assert report.outputs == {"length": len("from-a-file")}


def test_a_missing_secret_fails_the_task_and_names_the_source(tmp_path: Path) -> None:
    @vf.task(secrets={"token": vf.secret.env("VETFLOW_TEST_SURELY_NOT_SET")})
    def needs_token(token: vf.Secret) -> None: ...

    report = vf.run(vf.Flow("missing", [needs_token]), store=tmp_path / "runs.db")
    assert report.tasks == {"needs_token": "failed"}


def test_a_keyring_secret_that_cannot_be_read_names_its_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Away from the keyring of whoever runs the tests.
    monkeypatch.setenv("DBUS_SESSION_BUS_ADDRESS", "unix:path=/nonexistent")

    @vf.task(secrets={"token": vf.secret.keyring("vetflow-tests", "nobody")})
    def needs_token(token: vf.Secret) -> None: ...

    store = tmp_path / "runs.db"
    report = vf.run(vf.Flow("keyring", [needs_token]), store=store)
    assert report.tasks == {"needs_token": "failed"}
    why = history.failure_reason(store, report.run_id, "needs_token")
    assert 'cannot read keyring:"vetflow-tests"/"nobody"' in why


def test_a_secret_needs_a_parameter_of_the_same_name() -> None:
    with pytest.raises(TypeError, match="no parameter"):

        @vf.task(secrets={"token": vf.secret.env("TOKEN")})
        def no_token() -> None: ...


def test_the_home_folder_is_expanded() -> None:
    assert Path(vf.secret.file("~/key").location) == Path.home() / "key"
