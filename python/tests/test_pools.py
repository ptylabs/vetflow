"""``vf.pool``, slots that runs share through the store."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from history import vetflow_json

import vetflow as vf


def test_two_runs_share_the_slots_of_a_pool(tmp_path: Path) -> None:
    store = tmp_path / "runs.db"
    entered, leave = threading.Event(), threading.Event()
    api = vf.pool("aemet-api", slots=1)

    @vf.task(pool=api)
    def hold() -> str:
        entered.set()
        assert leave.wait(30)
        return "held"

    @vf.task(pool=api, timeout=20)
    def fetch() -> bool:
        return leave.is_set()

    first = vf.Flow("first", [hold], project="pools-test")
    second = vf.Flow("second", [fetch], project="pools-test")
    with ThreadPoolExecutor() as threads:
        holding = threads.submit(vf.run, first, store=store)
        try:
            assert entered.wait(30)
            waiting = threads.submit(vf.run, second, store=store)
            waits = []
            deadline = time.monotonic() + 30
            while not waits:
                assert time.monotonic() < deadline, "nothing says that it waits"
                runs = vetflow_json(store, "runs", "--flow", "second")
                if runs:
                    shown = vetflow_json(store, "show", runs[0]["id"])
                    waits = shown["pool_waits"]
            assert (waits[0]["pool"], waits[0]["task"]) == ("aemet-api", "fetch")
            assert [t["state"] for t in shown["tasks"]] == ["pending"]
        finally:
            leave.set()
        assert holding.result().ok
        assert waiting.result().outputs["fetch"] is True


def test_a_pool_that_makes_no_sense_is_refused() -> None:
    with pytest.raises(ValueError, match="needs a name"):
        vf.pool("", slots=1)
    with pytest.raises(ValueError, match="at least 1, not 0"):
        vf.pool("api", slots=0)
    with pytest.raises(TypeError, match=r"pool takes vf.pool\(...\), not 'api'"):
        vf.task(pool="api")(lambda: None)  # type: ignore[arg-type]
