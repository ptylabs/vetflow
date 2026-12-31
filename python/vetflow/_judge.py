"""A verifier that asks a language model a yes or no question about a task's
output, through the official SDK of Anthropic or of any OpenAI-compatible
server. Each call is a step of the task, stored with its answer, its tokens, and
its cost when the model was given prices.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Iterable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal
from urllib.parse import urlsplit

from vetflow import _core
from vetflow._pool import Pool
from vetflow._verify import _TIMEOUT, Verifier, _Check
from vetflow.secret import SecretRef, env

# What the model has to answer with. The reason comes first, so the model
# explains itself before it decides.
_ANSWER_SCHEMA = {
    "type": "object",
    "properties": {
        "reason": {"type": "string"},
        "pass": {"type": "boolean"},
    },
    "required": ["reason", "pass"],
    "additionalProperties": False,
}

_INSTRUCTIONS = (
    "You check the output of one step of a pipeline. Answer the question about"
    " the output with pass true for yes or false for no, and a short reason."
    " When the answer is no, the reason says what is wrong, so that the step can"
    " fix it. Judge only from the output and the inputs you are shown."
)

# What the model answered, still to be checked, and the input and output tokens
# of the call when the provider counted them.
_Answer = tuple[Any, tuple[int, int] | None]

# Tests replace this with a function that returns an httpx client serving
# recorded responses, so they make no network calls.
_http_client: Callable[[], Any] | None = None


@dataclass(frozen=True)
class JudgeModel:
    """A model for ``vf.judge``. Made with ``vf.anthropic`` or ``vf.openai``."""

    __module__ = "vetflow"

    provider: Literal["anthropic", "openai"]
    name: str
    api_key: SecretRef | None
    base_url: str | None
    # Price of a million input tokens and of a million output tokens.
    price: tuple[float, float] | None
    max_tokens: int

    @property
    def sends_to(self) -> str:
        """What policies on labelled data call the service, the host of the
        server when it is not the provider's own."""
        if self.base_url is None:
            return self.provider
        host = urlsplit(self.base_url).hostname or self.base_url
        # Such as eu.api.openai.com, which is still OpenAI.
        return "openai" if host.endswith(".openai.com") else host


def anthropic(
    model: str,
    *,
    api_key: SecretRef | None = None,
    price: tuple[float, float] | None = None,
    max_tokens: int = 1024,
) -> JudgeModel:
    """A Claude model, through the ``anthropic`` SDK, which comes with
    ``pip install 'vetflow[anthropic]'``.

    ``api_key`` is where the key comes from, the ``ANTHROPIC_API_KEY``
    environment variable unless given. ``price`` is what a million input
    tokens and a million output tokens cost, so each call records its
    cost, in that currency. Without it only the tokens are recorded.
    """
    return JudgeModel(
        "anthropic",
        model,
        api_key or env("ANTHROPIC_API_KEY"),
        None,
        _price(price),
        _max_tokens(max_tokens),
    )


def openai(
    model: str,
    *,
    base_url: str | None = None,
    api_key: SecretRef | None = None,
    price: tuple[float, float] | None = None,
    max_tokens: int = 1024,
) -> JudgeModel:
    """A model behind the OpenAI API or any server compatible with it, such as
    Ollama, vLLM or LM Studio, through the ``openai`` SDK, which comes with
    ``pip install 'vetflow[openai]'``. The server has to support structured
    output with a JSON schema.

    ``base_url`` is the server's address, the OpenAI API unless given.
    ``api_key`` is where the key comes from, the ``OPENAI_API_KEY``
    environment variable unless given, or nothing with a ``base_url``, since
    local servers usually need no key. ``price`` works as in ``vf.anthropic``.
    """
    if api_key is None and base_url is None:
        api_key = env("OPENAI_API_KEY")
    return JudgeModel(
        "openai", model, api_key, base_url, _price(price), _max_tokens(max_tokens)
    )


def judge(
    question: str,
    model: JudgeModel,
    *,
    sees: Iterable[str] = (),
    name: str = "judge",
    pool: Pool | None = None,
    timeout: float | timedelta = _TIMEOUT,
) -> Verifier:
    """A verifier that asks ``model`` a yes or no question about the output,
    and passes when the answer is yes. The model's reason is the feedback of
    a rejection, so ``vf.repair`` can send it back to the task.

    The model sees the output and, from ``sees``, the outputs of the tasks
    this one runs after, so it can compare a summary with its source. It sees
    nothing else. ``name`` is how its verdicts are stored, and two judges on
    one task need different names. With a ``pool`` each question waits for a
    slot of it, like a call inside ``ctx.turn``. When the answer takes longer
    than ``timeout``, in seconds or a ``timedelta``, the attempt fails with an
    error. The wait for the pool does not count.

    For the policies of ``vf.deny`` it sends that to ``anthropic``, to
    ``openai``, or to the host of the model's ``base_url``.
    """
    if not isinstance(model, JudgeModel):
        raise TypeError(
            f"vf.judge needs a model such as vf.anthropic(...), not {model!r}"
        )
    if not question.strip():
        raise ValueError("vf.judge needs a question")
    if pool is not None and not isinstance(pool, Pool):
        raise TypeError(f"vf.judge: pool takes vf.pool(...), not {pool!r}")
    sees = list(sees)
    ask = _ask_anthropic if model.provider == "anthropic" else _ask_openai

    def verdict(check: _Check) -> str | None:
        prompt = _prompt(question, check.output, {s: check.inputs[s] for s in sees})
        request = json.dumps({"model": model.name, "prompt": prompt})
        step = check.calls.begin("ask", request)
        if isinstance(step, str):
            answer = json.loads(step)
        else:
            answer = _make_call(step, check.turn(pool), ask, model, prompt)
        return None if answer["pass"] else answer["reason"]

    # The key and the price change nothing in what the model is asked.
    identity = [question, model.provider, model.name, model.base_url or "", *sees]
    key = hashlib.sha256("\n".join(identity).encode()).hexdigest()[:16]
    return Verifier(
        name, verdict, key, sees=sees, sends_to=model.sends_to, timeout=timeout
    )


def _make_call(
    step: _core.OpenStep,
    turn: AbstractContextManager[None],
    ask: Callable[[JudgeModel, str], _Answer],
    model: JudgeModel,
    prompt: str,
) -> dict[str, Any]:
    """Asks the model once its ``turn`` comes and stores its answer in ``step``."""
    try:
        with turn:
            reply, usage = ask(model, prompt)
        if usage is not None:
            step.record_usage(*usage, _cost(model, *usage))
        answer = _answer(model, reply)
    except Exception as err:
        step.fail(f"{type(err).__name__}: {err}")
        raise
    step.succeed(json.dumps(answer))
    return answer


def _prompt(question: str, output: Any, inputs: dict[str, Any]) -> str:
    parts = [f"Question: {question}", f"<output>\n{_json(output)}\n</output>"]
    for task, value in inputs.items():
        parts.append(f'<input task="{task}">\n{_json(value)}\n</input>')
    return "\n\n".join(parts)


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2)


def _ask_anthropic(model: JudgeModel, prompt: str) -> _Answer:
    try:
        import anthropic
    except ImportError:
        raise ImportError(
            "vf.anthropic needs the anthropic package: pip install 'vetflow[anthropic]'"
        ) from None
    key = _core.read_secret(model.api_key) if model.api_key else None
    with anthropic.Anthropic(
        api_key=key.expose() if key else None, http_client=_client()
    ) as client:
        message = client.messages.create(
            model=model.name,
            max_tokens=model.max_tokens,
            system=_INSTRUCTIONS,
            messages=[{"role": "user", "content": prompt}],
            tools=[
                {
                    "name": "verdict",
                    "description": "Gives the answer to the question.",
                    "input_schema": _ANSWER_SCHEMA,
                }
            ],
            tool_choice={"type": "tool", "name": "verdict"},
        )
    used = (message.usage.input_tokens, message.usage.output_tokens)
    for block in message.content:
        if block.type == "tool_use":
            return block.input, used
    return None, used


def _ask_openai(model: JudgeModel, prompt: str) -> _Answer:
    try:
        import openai
    except ImportError:
        raise ImportError(
            "vf.openai needs the openai package: pip install 'vetflow[openai]'"
        ) from None
    key = _core.read_secret(model.api_key) if model.api_key else None
    # The SDK refuses to start without a key, and a local server ignores it.
    with openai.OpenAI(
        api_key=key.expose() if key else "none",
        base_url=model.base_url,
        http_client=_client(),
    ) as client:
        completion = client.chat.completions.create(
            model=model.name,
            max_completion_tokens=model.max_tokens,
            messages=[
                {"role": "system", "content": _INSTRUCTIONS},
                {"role": "user", "content": prompt},
            ],
            response_format={
                "type": "json_schema",
                "json_schema": {
                    "name": "verdict",
                    "strict": True,
                    "schema": _ANSWER_SCHEMA,
                },
            },
        )
    content = completion.choices[0].message.content
    try:
        answer = json.loads(content or "")
    except json.JSONDecodeError:
        answer = content
    # Some local servers do not count tokens.
    usage = completion.usage
    if usage is None:
        return answer, None
    return answer, (usage.prompt_tokens, usage.completion_tokens)


def _client() -> Any:
    return _http_client() if _http_client else None


def _answer(model: JudgeModel, answer: Any) -> dict[str, Any]:
    """The model's answer, refused unless it is a verdict."""
    if answer is None:
        raise ValueError(f"the judge {model.name} gave no verdict")
    if (
        not isinstance(answer, dict)
        or not isinstance(answer.get("pass"), bool)
        or not isinstance(answer.get("reason"), str)
    ):
        raise ValueError(f"the judge {model.name} answered {answer!r}, not a verdict")
    return answer


def _cost(model: JudgeModel, input_tokens: int, output_tokens: int) -> float | None:
    if model.price is None:
        return None
    input_price, output_price = model.price
    return (input_tokens * input_price + output_tokens * output_price) / 1_000_000


def _price(price: tuple[float, float] | None) -> tuple[float, float] | None:
    if price is None:
        return None
    if (
        not isinstance(price, tuple)
        or len(price) != 2
        or not all(isinstance(p, int | float) and p >= 0 for p in price)
    ):
        raise ValueError(
            "price is the cost of a million input tokens and of a million"
            f" output tokens, such as (3.0, 15.0), not {price!r}"
        )
    return (float(price[0]), float(price[1]))


def _max_tokens(max_tokens: int) -> int:
    whole = isinstance(max_tokens, int) and not isinstance(max_tokens, bool)
    if not whole or max_tokens < 1:
        raise ValueError(
            f"max_tokens must be a whole number of at least 1, not {max_tokens!r}"
        )
    return max_tokens
