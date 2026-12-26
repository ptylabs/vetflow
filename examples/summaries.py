"""A hundred summaries by a language model, checked, repaired and resumed.

    uv run python examples/summaries.py --crash
    uv run vetflow runs
    uv run python examples/summaries.py <run>
    uv run vetflow show <run>

It summarises a hundred rules that the US government published in June 2026,
saved in ``summaries/documents.json``. Every summary goes through a schema, a
limit on its length and a judge that compares it with its source, and a
rejected one goes back to the model with the reason, twice at most.

``--crash`` ends the process halfway, as a power cut would. Given the run it
left, the third command continues it without asking the model again for
anything that had finished, and writes ``summaries.md``. Running it once more
without a run takes every summary from the cache.

No key or network is needed, because the answers of a real model are saved in
``summaries/recorded.json`` and a small local server plays them back. It adds
every call it answers to ``calls.log``, next to the summaries. To use a real
model instead, name it, with its key in ``OPENAI_API_KEY``, or give the
address of any server compatible with the OpenAI API.

    uv run python examples/summaries.py --model <model> --documents 5
    uv run python examples/summaries.py --model <model> --url http://localhost:11434/v1
"""

import argparse
import datetime
import json
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import openai
import pydantic

import vetflow as vf

sys.path.insert(0, str(Path(__file__).parent / "summaries"))
import replay

DOCUMENTS = Path(__file__).parent / "summaries" / "documents.json"
WORD_LIMIT = 30
# What a million input and output tokens cost. Only an example, the real
# numbers are in the price list of the provider.
PRICE = (0.25, 2.0)
# The reservation of a process that died lasts 30 seconds.
RESERVATION_SECONDS = 30


@dataclass
class Document:
    number: str
    title: str
    published: str
    url: str
    text: str


class Summary(pydantic.BaseModel):
    agency: str
    takes_effect: datetime.date | None
    text: str


def short_enough(summary: Summary) -> bool:
    return len(summary.text.split()) <= WORD_LIMIT


def write_summary(
    document: Document, objections: list[str], model: str, url: str | None
) -> Any:
    """Asks the model for a summary, telling it what was wrong with the
    earlier ones. What comes back is only a `Summary` once `vf.schema` has looked."""
    prompt = (
        "Summarise this rule for someone with no legal background, in at most"
        f" {WORD_LIMIT} words. Say what changes and for whom. Answer in JSON with"
        " the fields agency, takes_effect (a date as YYYY-MM-DD, or null when the"
        f" text gives none) and text.\n\n{document.title}\n\n{document.text}"
    )
    if objections:
        prompt += "\n\nEarlier summaries were rejected. Fix this:\n"
        prompt += "\n".join(f"- {objection}" for objection in objections)
    with openai.OpenAI(
        base_url=url, api_key=os.environ.get("OPENAI_API_KEY", "none")
    ) as client:
        completion = client.chat.completions.create(
            model=model,
            messages=[{"role": "user", "content": prompt}],
            response_format={"type": "json_object"},
        )
    return json.loads(completion.choices[0].message.content or "")


def tasks_for(
    document: Document, model: str, url: str | None, crash: bool
) -> list[vf.Task]:
    """The two tasks of a document. The first one hands over its text, which
    is what the judge compares the summary with."""

    @vf.task(name=f"source-{document.number}")
    def source() -> Document:
        return document

    has_key = "OPENAI_API_KEY" in os.environ
    judge = vf.judge(
        "Is everything the summary says, including the agency and the date it"
        " takes effect, supported by the source?",
        vf.openai(
            model,
            base_url=url,
            api_key=vf.secret.env("OPENAI_API_KEY") if has_key else None,
            price=PRICE,
            # Room for a model that thinks before it answers.
            max_tokens=8192,
        ),
        sees=[source.name],
    )

    @vf.task(
        name=f"summary-{document.number}",
        cache=True,
        retries=2,
        depends_on=[source],
        verify=[
            vf.schema(),
            vf.check(short_enough, f"more than {WORD_LIMIT} words"),
            judge,
        ],
        on_reject=vf.repair(2),
    )
    def summary(feedback: vf.Feedback) -> Summary:
        if crash:
            print("the process dies here", flush=True)
            os._exit(1)
        return write_summary(document, feedback, model, url)

    return [source, summary]


def resume(flow: vf.Flow, run_id: str) -> vf.Report:
    """Continues the run, once the reservation of the process that died has
    expired."""
    give_up = time.monotonic() + RESERVATION_SECONDS + 10
    told = False
    while True:
        try:
            return vf.resume(flow, run_id)
        except RuntimeError as err:
            if "another process" not in str(err) or time.monotonic() > give_up:
                raise
            if not told:
                print("the run is still reserved by the process that died, waiting")
                told = True
            time.sleep(1)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("run", nargs="?", help="a run to continue")
    parser.add_argument("--crash", action="store_true", help="die halfway")
    parser.add_argument("--documents", type=int, default=100)
    parser.add_argument("--model", help="a real model instead of the saved answers")
    parser.add_argument("--url", help="an OpenAI-compatible server")
    parser.add_argument("--folder", type=Path, default=Path("summaries-demo"))
    args = parser.parse_args()
    args.folder.mkdir(parents=True, exist_ok=True)

    model, url = args.model, args.url
    if model is None:
        model, url = replay.MODEL, replay.start(args.folder / "calls.log")

    saved = json.loads(DOCUMENTS.read_text(encoding="utf-8"))[: args.documents]
    documents = [Document(**fields) for fields in saved]
    tasks = []
    for i, document in enumerate(documents):
        crash = args.crash and i == len(documents) // 2
        tasks += tasks_for(document, model, url, crash)
    flow = vf.Flow("summaries", tasks, project="summaries-example")

    report = resume(flow, args.run) if args.run else vf.run(flow)
    print(report)
    report.raise_for_failure()

    lines = ["# Rules published in June 2026", ""]
    for document in documents:
        summary = Summary(**report.outputs[f"summary-{document.number}"])
        effect = summary.takes_effect or "no date"
        lines.append(
            f"- [{document.title}]({document.url}), {summary.agency}, {effect}."
            f" {summary.text}"
        )
    path = args.folder / "summaries.md"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"summaries written to {path}")


if __name__ == "__main__":
    main()
