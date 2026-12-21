"""Plays back the answers of a real model, so the example is free and always
the same.

It is a local server that speaks as much of the OpenAI API as the example
needs. Each answer is found by the text of the question. After changing a
prompt or the documents, record the missing answers by running this file in
front of a real server and pointing the example at it. Delete
``recorded.json`` first to record all of them again.

    OPENAI_API_KEY=... python examples/summaries/replay.py https://api.openai.com/v1
    python examples/summaries.py --model <model> --url http://127.0.0.1:8377/v1
"""

import hashlib
import json
import os
import sys
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

RECORDED = Path(__file__).parent / "recorded.json"
MODEL = "qwen4-35b"
# Always the same, since the address of the judge's model is part of the cache
# key of the summaries.
PORT = 8377


def question_id(request: dict) -> str:
    """Identifies a request by the question, without the instructions."""
    question = request["messages"][-1]["content"]
    return hashlib.sha256(question.encode()).hexdigest()[:16]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers["Content-Length"]))
        try:
            status, answer = 200, self.server.answer(json.loads(body))
        except KeyError as missing:
            message = f"no answer recorded for question {missing}, record it again"
            status, answer = 404, {"error": {"message": message}}
        content = json.dumps(answer).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def log_message(self, *args: object) -> None:
        pass


class Player(ThreadingHTTPServer):
    """Answers from the recording and writes down each call it answers."""

    daemon_threads = True

    def __init__(self, calls: Path) -> None:
        super().__init__(("127.0.0.1", PORT), Handler)
        self.recorded = json.loads(RECORDED.read_text(encoding="utf-8"))
        self.calls = calls
        self.lock = threading.Lock()

    def answer(self, request: dict) -> dict:
        question = question_id(request)
        answer = self.recorded[question]
        with self.lock, self.calls.open("a") as log:
            log.write(question + "\n")
        return answer


class Recorder(ThreadingHTTPServer):
    """Passes each new question on to a real server and saves the answer."""

    daemon_threads = True

    def __init__(self, upstream: str) -> None:
        super().__init__(("127.0.0.1", PORT), Handler)
        self.upstream = upstream
        self.recorded = {}
        if RECORDED.exists():
            self.recorded = json.loads(RECORDED.read_text(encoding="utf-8"))
        self.lock = threading.Lock()

    def answer(self, request: dict) -> dict:
        question = question_id(request)
        # One at a time, which is all a model on a desktop can take.
        with self.lock:
            if question in self.recorded:
                return self.recorded[question]
            call = urllib.request.Request(
                f"{self.upstream}/chat/completions",
                json.dumps(request).encode(),
                {
                    "Authorization": f"Bearer {os.environ.get('OPENAI_API_KEY')}",
                    "Content-Type": "application/json",
                },
            )
            with urllib.request.urlopen(call, timeout=600) as response:
                answer = json.load(response)
            # What the client reads, without the timings and the reasoning.
            message = answer["choices"][0]["message"]
            kept = {
                "id": "recorded",
                "object": "chat.completion",
                "created": answer["created"],
                "model": answer["model"],
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": answer["choices"][0]["finish_reason"],
                        "message": {
                            "role": "assistant",
                            "content": message["content"],
                        },
                    }
                ],
                "usage": {
                    name: answer["usage"][name]
                    for name in ("prompt_tokens", "completion_tokens", "total_tokens")
                },
            }
            # An answer cut short by the token limit is no use to anyone.
            if kept["choices"][0]["finish_reason"] != "stop":
                return kept
            self.recorded[question] = kept
            text = json.dumps(self.recorded, ensure_ascii=False, indent=1)
            RECORDED.write_text(text + "\n", encoding="utf-8")
            print(len(self.recorded), message["content"], flush=True)
            return kept


def start(calls: Path) -> str:
    """Starts the player in the background and returns its address."""
    player = Player(calls)
    threading.Thread(target=player.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{PORT}/v1"


if __name__ == "__main__":
    Recorder(sys.argv[1]).serve_forever()
