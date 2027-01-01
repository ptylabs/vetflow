"""``vf.serve`` and ``Flow.schedule``, each in a child process so that it can
be stopped with a signal like a real service."""

import json
import signal
import socket
import subprocess
import sys
import textwrap
import time
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from history import task, vetflow_json

import vetflow as vf

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="sends signals")

FLOWS = textwrap.dedent(
    """
    import sys, time
    import vetflow as vf

    @vf.task
    def greet(name: str) -> str:
        return f"hello {name}"

    @vf.task
    def slow() -> str:
        if sys.argv[2] == "stall":
            print("slow started", flush=True)
            time.sleep(120)
        return "finally"

    every_second = vf.Flow("greet", [greet], project="serve-test")
    every_second.schedule("* * * * * *", params={"name": "ana"})
    once = vf.Flow("slow", [slow], project="serve-test")
    """
)


def start(script: Path, store: Path, mode: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, str(script), str(store), mode],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def runs(store: Path) -> list[dict[str, str]]:
    if not store.exists():
        return []
    out = subprocess.run(
        [sys.executable, "-m", "vetflow", "--store", str(store), "--json", "runs"],
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(out.stdout)


def wait_for(condition, timeout: float) -> None:  # type: ignore[no-untyped-def]
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.2)


@pytest.mark.parametrize("stop", [signal.SIGTERM, signal.SIGINT])
def test_serve_runs_schedules_and_stops_on_a_signal(
    tmp_path: Path, stop: signal.Signals
) -> None:
    script = tmp_path / "flows.py"
    script.write_text(
        FLOWS + "vf.serve([every_second], store=sys.argv[1])\nprint('stopped')\n"
    )
    store = tmp_path / "runs.db"
    child = start(script, store, "quick")

    def greeted() -> bool:
        return any(
            r["flow"] == "greet" and r["state"] == "succeeded" for r in runs(store)
        )

    wait_for(greeted, timeout=20)
    child.send_signal(stop)
    stdout, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr
    assert stdout.strip() == "stopped"
    assert "schedule fired" in stderr
    assert "daemon stopping" in stderr


def test_the_next_serve_finishes_a_run_killed_halfway(tmp_path: Path) -> None:
    script = tmp_path / "flows.py"
    script.write_text(
        FLOWS
        + "if sys.argv[3:] == ['run']:\n"
        + "    vf.run(once, store=sys.argv[1])\n"
        + "else:\n"
        + "    vf.serve([once], store=sys.argv[1])\n"
    )
    store = tmp_path / "runs.db"
    with subprocess.Popen(
        [sys.executable, str(script), str(store), "stall", "run"],
        stdout=subprocess.PIPE,
        text=True,
    ) as killed:
        assert killed.stdout is not None
        assert killed.stdout.readline().strip() == "slow started"
        killed.kill()
    assert [r["state"] for r in runs(store)] == ["running"]

    # The killed process still holds the run until its lease of 30 seconds
    # runs out, then the serving process takes it over.
    serving = start(script, store, "quick")
    wait_for(lambda: runs(store)[0]["state"] == "succeeded", timeout=60)
    serving.send_signal(signal.SIGTERM)
    _, stderr = serving.communicate(timeout=20)
    assert serving.returncode == 0, stderr


def test_a_schedule_needs_the_run_parameters() -> None:
    @vf.task
    def greet(name: str) -> str:
        return name

    with pytest.raises(TypeError, match="name"):
        vf.Flow("greet", [greet]).schedule("0 3 * * *")


def test_an_invalid_cron_is_reported_when_serving(tmp_path: Path) -> None:
    @vf.task
    def nothing() -> None: ...

    flow = vf.Flow("bad", [nothing]).schedule("every day")
    with pytest.raises(ValueError, match="every day"):
        vf.serve([flow], store=tmp_path / "runs.db")


OVERLAPPING = textwrap.dedent(
    """
    import sys, time
    import vetflow as vf

    # Each run of the task writes when it starts (+1) and ends (-1).
    @vf.task
    def slow() -> None:
        with open(sys.argv[2], "a") as f:
            f.write(f"{time.time()} 1\\n")
        time.sleep(2)
        with open(sys.argv[2], "a") as f:
            f.write(f"{time.time()} -1\\n")

    flow = vf.Flow("slow", [slow], project="serve-test")
    flow.schedule("* * * * * *", on_overlap="allow")
    max_runs = int(sys.argv[3]) if sys.argv[3:] else None
    vf.serve([flow], store=sys.argv[1], max_runs=max_runs)
    """
)


def most_at_once(events: Path) -> int:
    """The most task bodies that were running at the same time."""
    changes = sorted(
        (float(at), int(change))
        for at, change in (line.split() for line in events.read_text().splitlines())
    )
    running = most = 0
    for _, change in changes:
        running += change
        most = max(most, running)
    return most


@pytest.mark.parametrize("max_runs", [None, 1])
def test_on_overlap_and_max_runs(tmp_path: Path, max_runs: int | None) -> None:
    script = tmp_path / "flows.py"
    script.write_text(OVERLAPPING)
    store = tmp_path / "runs.db"
    events = tmp_path / "events.txt"
    args = [sys.executable, str(script), str(store), str(events)]
    if max_runs is not None:
        args.append(str(max_runs))
    child = subprocess.Popen(args, stderr=subprocess.PIPE, text=True)
    time.sleep(7)
    child.send_signal(signal.SIGTERM)
    _, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr
    if max_runs is None:
        assert most_at_once(events) >= 2
    else:
        assert most_at_once(events) == 1


def test_on_overlap_and_max_runs_reject_bad_values(tmp_path: Path) -> None:
    @vf.task
    def nothing() -> None: ...

    with pytest.raises(ValueError, match="on_overlap"):
        vf.Flow("bad", [nothing]).schedule("* * * * *", on_overlap="queue")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="max_runs"):
        vf.serve([vf.Flow("bad", [nothing])], store=tmp_path / "runs.db", max_runs=0)


def test_a_served_flow_is_run_from_the_terminal(tmp_path: Path) -> None:
    script = tmp_path / "flows.py"
    script.write_text(
        FLOWS
        + "greeting = vf.Flow('greeting', [greet], project='serve-test')\n"
        + "vf.serve([greeting], store=sys.argv[1])\n"
    )
    store = tmp_path / "runs.db"
    child = start(script, store, "quick")

    def run() -> subprocess.CompletedProcess[str]:
        command = [sys.executable, "-m", "vetflow", "--store", str(store)]
        command += ["run", "greeting", "--param", "name=eva", "--wait"]
        return subprocess.run(command, capture_output=True, text=True, timeout=60)

    # It fails until the other process says that it serves the flow.
    finished = run()
    deadline = time.monotonic() + 20
    while finished.returncode != 0 and time.monotonic() < deadline:
        time.sleep(0.2)
        finished = run()
    child.send_signal(signal.SIGTERM)
    child.communicate(timeout=20)
    assert finished.returncode == 0, finished.stderr
    assert "greet  done" in finished.stdout
    assert [r["state"] for r in runs(store)] == ["succeeded"]


def test_serve_tells_when_a_flow_or_a_run_is_late(tmp_path: Path) -> None:
    script = tmp_path / "flows.py"
    script.write_text(
        FLOWS
        + textwrap.dedent(
            """
            def tell(late):
                of = late.run_id is None
                print(late.flow, of, late.limit, late.message, flush=True)

            never = vf.Flow(
                "never", [slow], project="serve-test", succeeds_every=0.2, on_late=tell
            )
            long = vf.Flow(
                "long", [slow], project="serve-test", takes_at_most=0.3, on_late=tell
            ).schedule("* * * * * *", max_runs=1)
            vf.serve([never, long], store=sys.argv[1])
            """
        )
    )
    child = start(script, tmp_path / "runs.db", "stall")
    assert child.stdout is not None
    lines = {child.stdout.readline().strip() for _ in range(3)}
    child.kill()
    child.communicate()
    [run] = runs(tmp_path / "runs.db")
    assert lines == {
        "slow started",
        "never True 0:00:00.200000 never has not succeeded for more than 200ms",
        f"long False 0:00:00.300000 run {run['id']} of long has been going for more"
        " than 300ms",
    }


def test_a_task_ends_its_schedule_from_python(tmp_path: Path) -> None:
    script = tmp_path / "flows.py"
    script.write_text(
        textwrap.dedent(
            """
            import sys
            import vetflow as vf

            @vf.task
            def collect(ctx: vf.Context) -> str:
                ctx.end_schedule()
                return "that was all"

            study = vf.Flow("study", [collect], project="serve-test")
            study.schedule("* * * * * *", until="2999-12-31", max_runs=9)
            vf.serve([study], store=sys.argv[1])
            """
        )
    )
    store = tmp_path / "runs.db"
    child = start(script, store, "quick")

    def ended() -> bool:
        if not runs(store):
            return False
        [schedule] = vetflow_json(store, "schedules")
        return "ended by `collect`" in (schedule["ended_why"] or "")

    wait_for(ended, timeout=20)
    child.send_signal(signal.SIGTERM)
    _, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr


def test_an_end_that_makes_no_sense_is_refused() -> None:
    @vf.task
    def collect() -> None: ...

    flow = vf.Flow("study", [collect], project="serve-test")
    with pytest.raises(ValueError, match="max_runs must be at least 1"):
        flow.schedule("0 3 * * *", max_runs=0)
    flow.schedule("0 3 * * *", until="next spring")
    with pytest.raises(ValueError, match="`next spring` is not a day or a time"):
        vf.serve([flow])


def test_a_flow_runs_after_runs_of_another_and_reads_what_they_returned(
    tmp_path: Path,
) -> None:
    script = tmp_path / "after.py"
    script.write_text(
        textwrap.dedent(
            """
            import sys
            import vetflow as vf

            @vf.task
            def read() -> int:
                return 7

            @vf.task
            def total(ctx: vf.Context, after_runs: list[str]) -> list[int]:
                return [ctx.output_of(run, read, returns=int) for run in after_runs]

            readings = vf.Flow("readings", [read], project="serve-test")
            readings.schedule(every=0.3, max_runs=4)
            report = vf.Flow("report", [total], project="serve-test")
            report.schedule(after=vf.after(readings, count=2))
            vf.serve([readings, report], store=sys.argv[1])
            """
        )
    )
    store = tmp_path / "runs.db"
    child = start(script, store, "quick")

    def reports() -> list[dict[str, str]]:
        return [r for r in runs(store) if r["flow"] == "report" and r["state"]]

    wait_for(lambda: [r["state"] for r in reports()] == ["succeeded"] * 2, timeout=30)
    child.send_signal(signal.SIGTERM)
    _, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr
    for run in reports():
        assert task(store, run["id"], "total")["output"] == [7, 7]


def test_an_event_starts_a_run_with_its_data(tmp_path: Path) -> None:
    script = tmp_path / "orders.py"
    script.write_text(
        textwrap.dedent(
            """
            import sys
            import pydantic
            import vetflow as vf

            class Order(pydantic.BaseModel):
                id: int

            @vf.task
            def take(event: Order) -> int:
                return event.id

            orders = vf.Flow("orders", [take], project="serve-test")
            orders.schedule(event="order.created")
            vf.serve([orders], store=sys.argv[1])
            """
        )
    )
    store = tmp_path / "runs.db"
    child = start(script, store, "quick")
    wait_for(lambda: store.exists() and vetflow_json(store, "schedules"), timeout=30)
    vf.send_event("order.created", {"id": 7}, project="serve-test", store=store)
    # Without a project it is the one of this file, which has no such flow.
    vf.send_event("order.created", {"id": 8}, store=store)
    wait_for(lambda: [r["state"] for r in runs(store)] == ["succeeded"], timeout=30)
    child.send_signal(signal.SIGTERM)
    _, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr
    assert task(store, runs(store)[0]["id"], "take")["output"] == 7
    with pytest.raises(ValueError, match="without a name"):
        vf.send_event("", store=store)


def test_a_file_starts_a_run_with_its_path(tmp_path: Path) -> None:
    script = tmp_path / "inbox.py"
    script.write_text(
        textwrap.dedent(
            """
            import sys
            from pathlib import Path
            import vetflow as vf

            @vf.task
            def read(files: list[Path]) -> list[str]:
                return [file.read_text() for file in files]

            inbox = vf.Flow("inbox", [read], project="serve-test")
            inbox.schedule(files=Path(__file__).parent / "*.txt", settle=0.2)
            vf.serve([inbox], store=sys.argv[1])
            """
        )
    )
    store = tmp_path / "runs.db"
    child = start(script, store, "quick")
    wait_for(
        lambda: store.exists() and vetflow_json(store, "schedules"),
        timeout=30,
    )
    (tmp_path / "order.txt").write_text("two bags")
    wait_for(lambda: [r["state"] for r in runs(store)] == ["succeeded"], timeout=30)
    child.send_signal(signal.SIGTERM)
    _, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr
    assert task(store, runs(store)[0]["id"], "read")["output"] == ["two bags"]


def test_a_schedule_says_when_in_one_way() -> None:
    @vf.task
    def collect() -> None: ...

    flow = vf.Flow("study", [collect], project="serve-test")
    with pytest.raises(
        TypeError, match="one of cron, at, every, after, event and files"
    ):
        flow.schedule()
    with pytest.raises(
        TypeError, match="one of cron, at, every, after, event and files"
    ):
        flow.schedule("0 3 * * *", every=60)
    with pytest.raises(TypeError, match="since only goes with every"):
        flow.schedule("0 3 * * *", since="end")
    with pytest.raises(ValueError, match="every must be 0 or more"):
        flow.schedule(every=timedelta(hours=-1))
    with pytest.raises(TypeError, match=r"after takes vf\.after"):
        flow.schedule(after="other")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="count must be at least 1"):
        vf.after("other", count=0)
    with pytest.raises(TypeError, match="event is given by vetflow"):
        flow.schedule(event="order", params={"event": 1})
    with pytest.raises(TypeError, match="after_runs is given by vetflow"):
        flow.schedule(after=vf.after("other"), params={"after_runs": []})
    # It is fine that no task reads the runs, so these only fail for being its own.
    flow.schedule(at=datetime(2999, 12, 24, 9), tz="Europe/Madrid")
    flow.schedule(after=vf.after(flow))
    with pytest.raises(ValueError, match="which is the flow itself"):
        vf.serve([flow])


def test_serve_gives_metrics_to_prometheus(tmp_path: Path) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    script = tmp_path / "flows.py"
    script.write_text(
        FLOWS + f"vf.serve([every_second], store=sys.argv[1], metrics={port})\n"
    )
    child = start(script, tmp_path / "runs.db", "quick")
    line = (
        'vetflow_runs_ended_total{project="serve-test",flow="greet",state="succeeded"}'
    )

    def counted() -> bool:
        try:
            url = f"http://127.0.0.1:{port}/metrics"
            with urllib.request.urlopen(url, timeout=5) as answer:
                return line in answer.read().decode()
        except OSError:
            return False

    wait_for(counted, timeout=20)
    child.send_signal(signal.SIGTERM)
    _, stderr = child.communicate(timeout=20)
    assert child.returncode == 0, stderr
    with pytest.raises(ValueError, match="metrics must be a port or an address"):
        vf.serve([], metrics="localhost")
