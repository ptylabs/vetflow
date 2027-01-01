"""What a flow calls when its runs end, and the webhook against a local server."""

import json
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

import vetflow as vf
from vetflow import _hooks


@vf.task
def load(ok: bool) -> int:
    if not ok:
        raise ValueError("customer 4711 has no address")
    return 3


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


def test_a_hook_gets_the_report_of_the_run_that_ended(store: Path) -> None:
    ended: list[tuple[str, vf.Report]] = []

    async def failed(report: vf.Report) -> None:
        ended.append(("failure", report))

    flow = vf.Flow(
        "etl",
        [load],
        on_success=lambda report: ended.append(("success", report)),
        on_failure=failed,
    )
    good = vf.run(flow, store=store, ok=True)
    bad = vf.run(flow, store=store, ok=False)
    assert ended == [("success", good), ("failure", bad)]
    assert good.outputs == {"load": 3}
    vf.replay(flow, good.run_id, store=store)
    assert len(ended) == 2


def test_a_run_that_waits_for_a_person_tells_who_has_to_decide(store: Path) -> None:
    @vf.task(verify=[vf.approve("the editor")])
    def draft() -> str:
        return "good news"

    told: list[vf.Report] = []
    flow = vf.Flow("news", [draft], on_waiting=told.append)
    run = vf.run(flow, store=store)
    assert run.state == "waiting"
    assert told == [run]
    assert run.asked == {"draft": "the editor"}
    vf.resume(flow, run.run_id, store=store)
    assert len(told) == 1


def test_a_hook_that_raises_is_printed_and_the_run_stays_as_it_was(
    store: Path, capfd: pytest.CaptureFixture[str]
) -> None:
    def hook(report: vf.Report) -> None:
        raise RuntimeError("the mail server is down")

    report = vf.run(vf.Flow("etl", [load], on_success=hook), store=store, ok=True)
    assert report.ok
    printed = capfd.readouterr().err
    assert f"the hook of run {report.run_id} failed" in printed
    assert "RuntimeError: the mail server is down" in printed


def test_a_hook_has_to_be_a_function() -> None:
    with pytest.raises(TypeError, match="takes the report"):
        vf.Flow("etl", [load], on_failure="https://example.com")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="where to find the address"):
        vf.webhook("https://example.com")  # type: ignore[arg-type]


class Service:
    """Answers with each status in turn, and keeps what it was sent. A status of
    0 waits longer than a request may take."""

    def __init__(self) -> None:
        self.answers: list[int] = []
        self.got: list[tuple[str, bytes]] = []
        service = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                body = self.rfile.read(int(self.headers["Content-Length"]))
                service.got.append((self.headers["Content-Type"], body))
                status = service.answers.pop(0)
                if status == 0:
                    time.sleep(1)
                    self.close_connection = True
                    return
                self.send_response(status)
                self.end_headers()

            def log_message(self, *args: Any) -> None: ...

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/token-abc"


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> Iterator[Service]:
    service = Service()
    monkeypatch.setenv("ALERT_URL", service.url)
    monkeypatch.setattr(_hooks, "_TIMEOUT", 0.3)
    monkeypatch.setattr(_hooks, "_WAITS", (0.01, 0.01))
    thread = threading.Thread(target=service.server.serve_forever)
    thread.start()
    yield service
    service.server.shutdown()
    thread.join()
    service.server.server_close()


ALERT = vf.webhook(vf.secret.env("ALERT_URL"))


def test_the_webhook_says_what_failed_and_not_why(
    store: Path, service: Service
) -> None:
    service.answers = [204]
    flow = vf.Flow("etl", [load], on_failure=ALERT)
    report = vf.run(flow, store=store, ok=False)
    [(kind, body)] = service.got
    assert kind == "application/json"
    assert json.loads(body) == {
        "run": report.run_id,
        "state": "failed",
        "failed": ["load"],
    }


@pytest.mark.parametrize("answers", [[503, 200], [0, 429, 200]])
def test_the_webhook_tries_again_when_the_service_is_down_or_slow(
    service: Service, answers: list[int]
) -> None:
    service.answers = list(answers)
    ALERT(vf.Report("01", "failed", {}, {}))
    assert len(service.got) == len(answers)


@pytest.mark.parametrize(
    ("answers", "problem"),
    [([404, 200], "it answered 404"), ([500, 500, 500, 200], "it answered 500")],
)
def test_a_webhook_that_is_not_delivered_never_tells_its_address(
    service: Service, answers: list[int], problem: str
) -> None:
    service.answers = list(answers)
    with pytest.raises(RuntimeError, match=problem) as error:
        ALERT(vf.Report("01", "failed", {}, {}))
    assert "token-abc" not in str(error.value)
    assert service.answers == [200], "it gave up before"


def test_a_webhook_without_a_server_or_with_another_scheme_fails(
    service: Service, monkeypatch: pytest.MonkeyPatch
) -> None:
    report = vf.Report("01", "failed", {}, {})
    monkeypatch.setenv("ALERT_URL", "http://127.0.0.1:1/token-abc")
    with pytest.raises(RuntimeError, match="not delivered") as error:
        ALERT(report)
    assert "token-abc" not in str(error.value)
    monkeypatch.setenv("ALERT_URL", "file:///etc/token-abc")
    with pytest.raises(ValueError, match="not an http or https") as refused:
        ALERT(report)
    assert "token-abc" not in str(refused.value)


def test_the_webhook_says_who_has_to_decide(service: Service) -> None:
    service.answers = [200]
    ALERT(vf.Report("01", "waiting", {"draft": "waiting"}, {}, {"draft": "ana"}))
    sent = {"run": "01", "state": "waiting", "failed": [], "asked": {"draft": "ana"}}
    assert json.loads(service.got[0][1]) == sent


def test_a_body_of_text_is_sent_as_it_is(service: Service) -> None:
    service.answers = [200]
    hook = vf.webhook(vf.secret.env("ALERT_URL"), body=lambda r: f"etl {r.state} ñ")
    hook(vf.Report("01", "failed", {}, {}))
    assert service.got == [("text/plain; charset=utf-8", "etl failed ñ".encode())]


def test_the_webhook_says_what_is_late(service: Service) -> None:
    late = vf.Late(
        project="shop",
        flow="etl",
        run_id=None,
        since=datetime.now(UTC),
        limit=timedelta(days=1),
        is_over=False,
        ended=None,
        message="etl has not succeeded for more than 1d",
    )
    service.answers = [204]
    ALERT(late)
    [(_, body)] = service.got
    assert json.loads(body) == {
        "flow": "etl",
        "run": None,
        "late": True,
        "message": "etl has not succeeded for more than 1d",
    }


def test_limits_that_make_no_sense_are_refused() -> None:
    with pytest.raises(ValueError, match="on_late is never called"):
        vf.Flow("etl", [load], on_late=print)
    with pytest.raises(ValueError, match="takes_at_most must be over 0"):
        vf.Flow("etl", [load], takes_at_most=0)
