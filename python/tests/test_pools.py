"""``vf.pool``, slots that runs share through the store."""

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from history import reasons, vetflow_json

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


def test_a_rate_and_a_retry_after_space_the_calls(tmp_path: Path) -> None:
    model = vf.pool("model", starts=2, per=0.5)
    started: list[float] = []

    @vf.task(pool=model, retries=1, retry_delay=60)
    def ask() -> str:
        started.append(time.monotonic())
        if len(started) == 1:
            raise vf.RetryAfter(0.2, "too many requests")
        return "answer"

    flow = vf.Flow("ask", [ask], project="pools-test")
    first = vf.run(flow, store=tmp_path / "runs.db")
    assert first.ok
    assert vf.run(flow, store=tmp_path / "runs.db").ok
    assert started[1] - started[0] >= 0.2
    # The third start waits until the first one is half a second old.
    assert started[2] - started[0] > 0.4
    [reason] = reasons(tmp_path / "runs.db", first.run_id, "ask")
    assert "RetryAfter: too many requests" in reason


def test_calls_take_turns_that_do_not_count_for_the_timeout(tmp_path: Path) -> None:
    api = vf.pool("api", slots=1)
    lock = threading.Lock()
    busy, most = 0, 0

    def enter(by: int) -> None:
        nonlocal busy, most
        with lock:
            busy += by
            most = max(most, busy)

    @vf.task(timeout=1.7)
    def plain(ctx: vf.Context) -> int:
        def call(_i: int) -> int:
            with ctx.turn(api):
                enter(1)
                time.sleep(0.3)
                enter(-1)
            return 1

        return sum(ctx.step("call", call, request=i) for i in range(3))

    @vf.task(timeout=1.7)
    async def together(ctx: vf.Context) -> int:
        async def call(_i: int) -> int:
            async with ctx.turn_async(api):
                enter(1)
                await asyncio.sleep(0.3)
                enter(-1)
            return 1

        calls = [ctx.step_async("call", call, request=i) for i in range(3)]
        return sum(await asyncio.gather(*calls))

    flow = vf.Flow("calls", [plain, together], project="pools-test")
    report = vf.run(flow, store=tmp_path / "runs.db")
    assert report.outputs == {"plain": 3, "together": 3}
    assert most == 1


def test_a_call_that_gives_up_its_wait_leaves_the_slot_free(tmp_path: Path) -> None:
    api = vf.pool("api", slots=1)

    @vf.task(timeout=20)
    async def impatient(ctx: vf.Context) -> str:
        async def wait() -> None:
            async with ctx.turn_async(api):
                raise AssertionError("the slot is taken")

        async with ctx.turn_async(api):
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(wait(), 0.2)
        # The wait that was given up gets the slot now, and has to let it go.
        await asyncio.sleep(0.3)
        async with ctx.turn_async(api):
            return "free"

    flow = vf.Flow("calls", [impatient], project="pools-test")
    assert vf.run(flow, store=tmp_path / "runs.db").outputs["impatient"] == "free"


def test_a_pool_that_makes_no_sense_is_refused() -> None:
    with pytest.raises(ValueError, match="needs a name"):
        vf.pool("", slots=1)
    with pytest.raises(ValueError, match="needs slots or starts"):
        vf.pool("api")
    with pytest.raises(ValueError, match="per must be above 0"):
        vf.pool("api", starts=1, per=0)
    with pytest.raises(ValueError, match="seconds must be 0 or more"):
        vf.RetryAfter(-1)
    with pytest.raises(ValueError, match="at least 1, not 0"):
        vf.pool("api", slots=0)
    with pytest.raises(TypeError, match=r"pool takes vf.pool\(...\), not 'api'"):
        vf.task(pool="api")(lambda: None)  # type: ignore[arg-type]
