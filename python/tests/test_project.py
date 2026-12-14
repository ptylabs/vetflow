"""Flows belong to a project, so that projects can share one store."""

import sqlite3
import subprocess
import sys
import textwrap
from pathlib import Path

import vetflow as vf
from vetflow._flow import _default_project

CALLS: list[str] = []


@vf.task(cache=True)
def extract() -> list[int]:
    CALLS.append("extract")
    return [1, 2, 3]


def test_the_project_is_named_in_the_nearest_pyproject(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "weather"\n')
    nested = tmp_path / "src" / "flows"
    nested.mkdir(parents=True)
    assert _default_project(nested) == "weather"


def test_a_pyproject_without_a_name_gives_its_folder(tmp_path: Path) -> None:
    project = tmp_path / "sales"
    project.mkdir()
    (project / "pyproject.toml").write_text("[tool.ruff]\n")
    assert _default_project(project) == "sales"


def test_a_flow_takes_the_project_of_the_file_that_creates_it(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "weather"\n')
    script = tmp_path / "flows.py"
    script.write_text(
        textwrap.dedent(
            """
            import vetflow as vf
            print(vf.Flow("etl", []).project)
            """
        )
    )
    out = subprocess.run(
        [sys.executable, str(script)], capture_output=True, text=True, check=True
    )
    assert out.stdout.strip() == "weather"


def test_this_repository_is_the_project_vetflow() -> None:
    assert vf.Flow("etl", []).project == "vetflow"


def test_two_projects_with_the_same_flow_keep_their_own_cache(tmp_path: Path) -> None:
    store = tmp_path / "shared.db"
    CALLS.clear()
    weather = vf.Flow("etl", [extract], project="weather")
    sales = vf.Flow("etl", [extract], project="sales")

    assert vf.run(weather, store=store).ok
    assert vf.run(sales, store=store).ok
    assert vf.run(weather, store=store).ok
    assert CALLS == ["extract", "extract"]

    with sqlite3.connect(store) as db:
        projects = [row[0] for row in db.execute("SELECT project FROM runs")]
    assert sorted(projects) == ["sales", "weather", "weather"]
