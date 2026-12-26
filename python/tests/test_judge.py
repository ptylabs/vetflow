"""vf.judge against recorded provider responses, so no test calls a network.
The OpenAI-compatible rejection was recorded from Qwen4 35B on llama.cpp, the
copy without usage drops its token counts, and the other responses follow
each provider's documented format. The nightly live job runs the same judges
against the real services.
"""

import json
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import history
import httpx2
import pytest

import vetflow as vf
from vetflow import _judge

FIXTURES = Path(__file__).parent / "fixtures" / "judge"


class Provider:
    """Serves recorded responses in order and keeps every request."""

    def __init__(self, *responses: str) -> None:
        self.responses = [json.loads((FIXTURES / r).read_text()) for r in responses]
        self.requests: list[httpx2.Request] = []

    def handle(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(request)
        return httpx2.Response(200, json=self.responses.pop(0))

    def body(self, index: int) -> dict[str, Any]:
        return json.loads(self.requests[index].content)


@pytest.fixture
def store(tmp_path: Path) -> Path:
    return tmp_path / "runs.db"


@pytest.fixture
def serve(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """Points every judge at a Provider made from the given responses."""

    def start(*responses: str) -> Provider:
        provider = Provider(*responses)
        monkeypatch.setattr(
            _judge,
            "_http_client",
            lambda: httpx2.Client(transport=httpx2.MockTransport(provider.handle)),
        )
        return provider

    yield start


def verdicts(store: Path, run_id: str) -> list[tuple[Any, ...]]:
    """Each verdict with what the call behind it used."""
    rows = []
    for v in history.verdicts(store, run_id):
        steps = history.task(store, run_id, v["task"])["steps"]
        [step] = [
            s
            for s in steps
            if s["attempt"] == v["attempt"] and s["step"] == f"{v['verifier']}/ask"
        ]
        usage = step["usage"] or {
            "input_tokens": None,
            "output_tokens": None,
            "cost": None,
        }
        rows.append(
            (
                v["attempt"],
                v["verifier"],
                int(v["passed"]),
                v["feedback"],
                usage["input_tokens"],
                usage["output_tokens"],
                usage["cost"],
            )
        )
    return rows


CLAUDE = vf.anthropic(
    "claude-haiku-4-5", api_key=vf.secret.env("JUDGE_KEY"), price=(1.0, 5.0)
)


@vf.task
def source() -> dict[str, int]:
    return {"sales_growth_percent": 8}


@vf.task
def notes() -> str:
    return "private notes the judge must not see"


FIGURES = vf.judge("Does it use only figures from the source?", CLAUDE, sees=["source"])


@vf.task(
    verify=[FIGURES],
    on_reject=vf.repair(1),
)
def summary(source: dict[str, int], notes: str, feedback: vf.Feedback) -> str:
    return "Sales rose 8%." if feedback else "Sales rose 12%."


def test_a_rejection_goes_back_to_the_task_and_the_verdicts_keep_their_cost(
    store: Path, serve: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("JUDGE_KEY", "sk-test-key")
    provider = serve("anthropic_reject.json", "anthropic_pass.json")

    report = vf.run(vf.Flow("judged", [source, notes, summary]), store=store)

    assert report.tasks["summary"] == "verified"
    assert report.outputs["summary"] == "Sales rose 8%."
    reason = "It says sales rose 12%, but the source says 8%."
    assert verdicts(store, report.run_id) == [
        (1, "judge", 0, reason, 412, 38, pytest.approx((412 * 1.0 + 38 * 5.0) / 1e6)),
        (2, "judge", 1, None, 430, 21, pytest.approx((430 * 1.0 + 21 * 5.0) / 1e6)),
    ]

    request = provider.requests[0]
    assert request.url.path == "/v1/messages"
    assert request.headers["authorization"] == "Bearer sk-test-key"
    body = provider.body(0)
    assert body["model"] == "claude-haiku-4-5"
    assert body["tool_choice"] == {"type": "tool", "name": "verdict"}
    prompt = body["messages"][0]["content"]
    assert "Does it use only figures from the source?" in prompt
    assert '"Sales rose 12%."' in prompt
    assert '"sales_growth_percent": 8' in prompt
    assert "private notes" not in prompt


@vf.task
def title() -> dict[str, str]:
    return {"body": "no title here"}


NO_TITLE = (
    'The output contains only a "body" field; there is no title (no title'
    " key/heading, and the body itself states there is no title)."
)

LOCAL = vf.openai("qwen3:8b", base_url="http://localhost:11434/v1")


@vf.task(verify=[vf.judge("Does it have a title?", LOCAL, name="has title")])
def page(title: dict[str, str]) -> dict[str, str]:
    return title


def test_an_openai_compatible_server_needs_no_key_and_records_tokens_only(
    store: Path, serve: Any
) -> None:
    provider = serve("openai_reject.json")

    report = vf.run(vf.Flow("local", [title, page]), store=store)

    assert report.tasks["page"] == "failed"
    assert verdicts(store, report.run_id) == [
        (1, "has title", 0, NO_TITLE, 122, 105, None)
    ]
    request = provider.requests[0]
    assert str(request.url) == "http://localhost:11434/v1/chat/completions"
    assert request.headers["authorization"] == "Bearer none"
    body = provider.body(0)
    assert body["response_format"]["json_schema"]["strict"] is True
    assert body["messages"][0]["role"] == "system"
    assert '"body": "no title here"' in body["messages"][1]["content"]


def test_an_answer_that_is_not_a_verdict_fails_the_attempt(
    store: Path, serve: Any
) -> None:
    serve("openai_not_a_verdict.json")

    report = vf.run(vf.Flow("vague", [title, page]), store=store)

    assert report.tasks["page"] == "failed"
    assert verdicts(store, report.run_id) == []
    reason = history.failure_reason(store, report.run_id, "page")
    assert "answered 'Yes, it looks fine.', not a verdict" in reason
    # The call was paid for, so what it used is kept.
    [step] = history.task(store, report.run_id, "page")["steps"]
    assert step["failed"]
    assert step["usage"]["input_tokens"] > 0


def test_a_retry_does_not_ask_the_judge_about_the_same_output_again(
    store: Path, serve: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("JUDGE_KEY", "sk-test-key")
    provider = serve("anthropic_pass.json")
    checked: list[int] = []

    def fails_once(output: str) -> bool:
        checked.append(1)
        if len(checked) == 1:
            raise ConnectionError("the other service is down")
        return True

    @vf.task(retries=1, verify=[vf.judge("Is it good?", CLAUDE), vf.check(fails_once)])
    def text() -> str:
        return "hello"

    report = vf.run(vf.Flow("twice", [text]), store=store)

    assert report.tasks["text"] == "verified"
    assert len(checked) == 2
    assert len(provider.requests) == 1


def test_a_missing_key_fails_the_attempt_and_names_its_source(
    store: Path, serve: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("JUDGE_KEY", raising=False)
    provider = serve()

    report = vf.run(vf.Flow("keyless", [source, notes, summary]), store=store)

    assert report.tasks["summary"] == "failed"
    assert provider.requests == []
    reason = history.failure_reason(store, report.run_id, "summary")
    assert "environment variable JUDGE_KEY is not set" in reason


def test_a_judge_can_only_see_tasks_the_task_runs_after() -> None:
    @vf.task(verify=[vf.judge("Is it right?", CLAUDE, sees=["notes"])])
    def alone() -> str:
        return "text"

    with pytest.raises(TypeError, match="sees `notes`, which the task does not"):
        vf.Flow("blind", [notes, alone])


def test_changing_the_question_or_model_changes_the_cache_key() -> None:
    keys = {
        vf.judge("Is it right?", CLAUDE).key,
        vf.judge("Is it short?", CLAUDE).key,
        vf.judge("Is it right?", vf.anthropic("claude-opus-4-1")).key,
        vf.judge("Is it right?", CLAUDE, sees=["source"]).key,
    }
    assert len(keys) == 4
    same_but_priced = vf.anthropic("claude-haiku-4-5", price=(9.0, 9.0))
    assert (
        vf.judge("Is it right?", same_but_priced).key
        == vf.judge("Is it right?", CLAUDE).key
    )


def test_bad_judge_settings_are_refused_where_they_are_written() -> None:
    with pytest.raises(TypeError, match="needs a model such as vf.anthropic"):
        vf.judge("Is it right?", "claude")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="needs a question"):
        vf.judge("  ", CLAUDE)
    with pytest.raises(ValueError, match="price is the cost of a million"):
        vf.anthropic("claude-haiku-4-5", price=(1.0,))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="price is the cost of a million"):
        vf.openai("gpt", price=(float("nan"), 1.0))
    with pytest.raises(ValueError, match="max_tokens must be a whole number"):
        vf.anthropic("claude-haiku-4-5", max_tokens=0)


def test_openai_reads_its_key_from_the_environment_unless_a_server_is_given() -> None:
    assert vf.openai("gpt").api_key == vf.secret.env("OPENAI_API_KEY")
    assert vf.openai("qwen", base_url="http://localhost:8080/v1").api_key is None
    assert vf.anthropic("claude").api_key == vf.secret.env("ANTHROPIC_API_KEY")


def test_a_server_that_counts_no_tokens_records_no_usage(
    store: Path, serve: Any
) -> None:
    serve("openai_reject_uncounted.json")

    report = vf.run(vf.Flow("uncounted", [title, page]), store=store)

    assert verdicts(store, report.run_id) == [
        (1, "has title", 0, NO_TITLE, None, None, None)
    ]


def test_a_claude_answer_without_the_verdict_tool_fails_the_attempt(
    store: Path, serve: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("JUDGE_KEY", "sk-test-key")
    serve("anthropic_text.json")

    report = vf.run(vf.Flow("chatty", [source, notes, summary]), store=store)

    assert report.tasks["summary"] == "failed"
    reason = history.failure_reason(store, report.run_id, "summary")
    assert "the judge claude-haiku-4-5 gave no verdict" in reason


@pytest.mark.parametrize(
    ("package", "ask"),
    [("anthropic", _judge._ask_anthropic), ("openai", _judge._ask_openai)],
)
def test_a_missing_provider_package_says_which_extra_to_install(
    package: str, ask: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, package, None)
    model = vf.anthropic("claude") if package == "anthropic" else vf.openai("gpt")
    with pytest.raises(ImportError, match=rf"pip install 'vetflow\[{package}\]'"):
        ask(model, "Is it right?")


def test_a_judge_waits_for_its_pool_and_a_stored_answer_does_not(
    store: Path, serve: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("JUDGE_KEY", "sk-test-key")
    provider = serve("anthropic_pass.json")
    # A second question would wait for half a minute.
    api = vf.pool("anthropic", slots=1, starts=1, per=30)
    checks = 0

    def flaky(output: str) -> bool:
        nonlocal checks
        checks += 1
        if checks == 1:
            raise RuntimeError("not now")
        return True

    @vf.task(
        verify=[vf.judge("Is it short?", CLAUDE, pool=api), vf.check(flaky)],
        retries=1,
    )
    def note() -> str:
        return "Sales rose 8%."

    started = time.monotonic()
    report = vf.run(vf.Flow("judged", [note]), store=store)
    assert report.tasks["note"] == "verified"
    assert time.monotonic() - started < 20
    assert (len(provider.requests), checks) == (1, 2)


def test_a_judge_leaves_its_slot_when_the_call_fails_and_shares_it_with_tasks(
    store: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("JUDGE_KEY", "sk-test-key")
    api = vf.pool("anthropic", slots=1)
    lock = threading.Lock()
    busy, most, asked = 0, 0, 0

    def use_the_service() -> None:
        nonlocal busy, most
        with lock:
            busy += 1
            most = max(most, busy)
        time.sleep(0.1)
        with lock:
            busy -= 1

    def answer(request: httpx2.Request) -> httpx2.Response:
        nonlocal asked
        use_the_service()
        with lock:
            asked += 1
            first = asked == 1
        if first:
            return httpx2.Response(400, json={"error": {"message": "bad"}})
        passes = json.loads((FIXTURES / "anthropic_pass.json").read_text())
        return httpx2.Response(200, json=passes)

    monkeypatch.setattr(
        _judge,
        "_http_client",
        lambda: httpx2.Client(transport=httpx2.MockTransport(answer)),
    )

    def write(name: str) -> vf.Task:
        @vf.task(
            name=name,
            pool=api,
            retries=1,
            verify=[vf.judge("Is it short?", CLAUDE, pool=api)],
        )
        def body() -> str:
            use_the_service()
            return name

        return body

    flow = vf.Flow("judged", [write(name) for name in ("a", "b", "c")])
    report = vf.run(flow, store=store)
    assert set(report.tasks.values()) == {"verified"}
    assert (most, asked) == (1, 4)


def test_a_judge_refuses_a_pool_that_is_only_a_name() -> None:
    with pytest.raises(TypeError, match=r"vf.judge: pool takes vf.pool\(...\)"):
        vf.judge("Is it short?", CLAUDE, pool="api")  # type: ignore[arg-type]
