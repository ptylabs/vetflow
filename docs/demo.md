# A hundred summaries

This demo shows in a few minutes what vetflow is for. It summarises a hundred
rules that the US government published in June 2026, checks every summary,
dies halfway, carries on and tells you what happened. The code is one file,
[`examples/summaries.py`](https://github.com/ptylabs/vetflow/blob/main/examples/summaries.py),
and CI runs it on every change.

The answers of a real model are saved next to it, and a small local server
plays them back, so it needs no key and costs nothing. It uses verifiers,
which come with the next release, so for now run it from a clone of the
repository, with Rust and [uv](https://docs.astral.sh/uv/) installed.

```sh
git clone https://github.com/ptylabs/vetflow
cd vetflow
```

## Kill it halfway

```sh
uv run python examples/summaries.py --crash
```

```text
the process dies here
```

With `--crash` the process ends without any cleaning up while it writes the
summary in the middle, as in a power cut. Every call the model answered until
then is in `summaries-demo/calls.log`, and with a paid model each of those
lines would be money spent.

## Carry on

`vetflow runs` gives the id of the run that was left behind. Pass it to the
same program.

```sh
uv run vetflow runs
uv run python examples/summaries.py <run>
```

The process that died had the run reserved, and the reservation takes up to 30
seconds to expire, so the program may wait a little first. Then it continues
with the summaries that were missing. The ones that had finished are not
written or judged again, which `calls.log` shows, and only the few that were
in progress when it died start over. [Crashes and
resume](durability.md) explains how.

The result is in `summaries-demo/summaries.md`. Running the program once more
without a run id starts a new run that takes every summary from the cache and
calls the model for none.

## Look at what happened

```sh
uv run vetflow show <run>
```

This is part of what it prints, with the long reasons cut.

```text
01MAAZGYJYEQ0C07WFN86J5A5Q  summaries-example  summaries  succeeded  started 2026-12-21 01:20:19  duration 31.4s

TASK                STATE     PREV     ATTEMPT  STARTED              DURATION  TOKENS  COST
source-2026-10849   done      running  1        2026-12-21 01:20:19  1ms       -       -
summary-2026-10849  verified  done     2        2026-12-21 01:20:19  6ms       2484    0.0031
summary-2026-10854  verified  done     1        2026-12-21 01:20:19  154ms     971     0.0010
...

summary-2026-10880 attempt 1 rejected by judge: [...] it says only 'poultry' growers, not specifically 'chicken' growers [...]
summary-2026-11082 attempt 2 rejected by short_enough: more than 30 words
...

the verifiers used 125815 tokens and cost 0.1380
```

`show` lists each task with its state and attempts, and the tokens and cost of
checking it. Below the table are the summaries that were rejected, by which
verifier and why. The prices are only an example, set at the top of the file,
and the cost covers the judge's calls. The calls that write the summaries
happen inside the task, where vetflow does not see them. `vetflow task
<run>/<task>` shows one summary with every verdict it got.

## How it works

Each document has two tasks. One hands over the text and the other writes the
summary, and these lines decide when a summary counts.

```python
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
    return write_summary(document, feedback, model, url)
```

The checks run from the cheapest to the most expensive, so the judge is not
asked about a summary that is too long anyway. `vf.repair(2)` runs the task
again with the reasons in `feedback`, twice at most. [Checking
outputs](verification.md) covers all of them.

## With a real model

Name a model to call it instead of the saved answers, with its key in
`OPENAI_API_KEY`. `--url` points it to any server compatible with the OpenAI
API, such as a local Ollama, and `--documents` keeps the bill small.

```sh
uv run python examples/summaries.py --model <model> --documents 5
```
