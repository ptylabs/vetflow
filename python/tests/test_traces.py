"""Runs sent as traces to an OpenTelemetry collector."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
from history import vetflow_json

import vetflow as vf


def test_a_run_goes_to_the_collector_of_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    received: list[tuple[str, str]] = []

    class Collector(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            received.append((self.path, body.decode()))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args: object) -> None:
            pass

    @vf.task
    def fetch(who: str) -> str:
        return f"a private output for {who}"

    flow = vf.Flow("report", [fetch], project="traces-test")
    store = tmp_path / "runs.db"
    # Nobody asked for traces yet.
    before = vf.run(flow, store=store, who="ana")
    assert before.ok

    with HTTPServer(("127.0.0.1", 0), Collector) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        address = f"http://127.0.0.1:{server.server_port}"
        monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", address)
        during = vf.run(flow, store=store, who="luis")
        sent = vetflow_json(store, "export", before.run_id)
        server.shutdown()
    assert during.ok
    assert sent == {"run": before.run_id, "spans": 2}

    assert [path for path, _ in received] == ["/v1/traces", "/v1/traces"]
    runs = []
    for _, body in received:
        assert "private" not in body
        assert "luis" not in body and "ana" not in body
        [scope] = json.loads(body)["resourceSpans"][0]["scopeSpans"]
        assert [span["name"] for span in scope["spans"]] == ["report", "fetch"]
        attributes = scope["spans"][0]["attributes"]
        runs += [a["value"] for a in attributes if a["key"] == "vetflow.run.id"]
    assert runs == [{"stringValue": r.run_id} for r in (during, before)]

    # The collector is gone, which is no problem of the run.
    assert vf.run(flow, store=store, who="eva").ok
