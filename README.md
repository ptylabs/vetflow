# vetflow

Durable, verifiable task orchestration for Rust and Python, with no server.

[![CI](https://github.com/ptylabs/vetflow/actions/workflows/ci.yml/badge.svg)](https://github.com/ptylabs/vetflow/actions/workflows/ci.yml)
[![PyPI](https://badgen.net/pypi/v/vetflow)](https://pypi.org/project/vetflow/)
[![crates.io](https://badgen.net/crates/v/vetflow)](https://crates.io/crates/vetflow)
[![MIT](https://badgen.net/badge/license/MIT/blue)](https://github.com/ptylabs/vetflow/blob/main/LICENSE)

Write a pipeline as plain functions. vetflow remembers what every step returned,
checks it before the next step uses it, and carries on where it stopped after a
crash. It is a library, and its state is one SQLite file.

```sh
pip install vetflow
```

## See it work

[examples/summaries.py](https://github.com/ptylabs/vetflow/blob/main/examples/summaries.py) summarises a hundred public
documents with a language model and checks every summary. A schema, a length
limit and a judge that compares it with its source all have to pass, and a
rejected summary goes back to the model with the reason. The answers of a real
model are saved with it, so it needs no key and costs nothing. From a clone of
this repository, with Rust and [uv](https://docs.astral.sh/uv/) installed, make
it die halfway and then carry on.

```sh
uv run python examples/summaries.py --crash
uv run vetflow runs
uv run python examples/summaries.py <run>
uv run vetflow show <run>
```

The second attempt keeps every summary that had finished and asks the model
only for the rest.

```text
the process dies here

01MAQT941A1VR3RNXJJ7XHSC4P  summaries-example  summaries  running

Report(01MAQT941A1VR3RNXJJ7XHSC4P succeeded, 100 done, 100 verified)
```

`vetflow show` then tells which summaries were rejected, why, and what checking
each one cost.

## Quick start

Tasks are plain functions. A parameter named like another task receives its
output, and any other parameter comes from the run.

```python
import vetflow as vf

@vf.task(cache=True, retries=2)
def extract(source: str) -> list[float]:
    return download(source)  # slow and flaky, so cached and retried

@vf.task
def total(extract: list[float]) -> float:
    return sum(extract)

flow = vf.Flow("etl", [extract, total])
report = vf.run(flow, source="sensors.csv")
print(report.state, report.outputs["total"])
```

Every state change goes to one store per user, kept in the system's data
folder and shared by every vetflow program on the machine, so nothing is
written into the repository. Run it again and `extract` comes from the cache,
and if the process dies halfway, `vf.resume(flow, run_id)` carries on where it
stopped. `vetflow runs` and `vetflow show <run>` show what happened, from any
folder, much like `docker ps`. A full example is in [examples/etl.py](https://github.com/ptylabs/vetflow/blob/main/examples/etl.py).

`vetflow ui` shows the same on a web page of your machine, and `vetflow top` in the
terminal.

![A run with a retried task and another that waits for approval](https://raw.githubusercontent.com/ptylabs/vetflow/main/docs/images/ui-run.png)

`pip install vetflow` brings the `vetflow` command too. In a Rust project it is
`cargo add vetflow`, and `cargo install vetflow-cli` for the command.

To run a flow every night, give it a schedule and leave `vf.serve` running. It
finishes the runs that a crash left halfway, and it can tell someone when one
fails.

```python
flow = vf.Flow("etl", [extract, total], on_failure=vf.webhook(vf.secret.env("ALERT_URL")))
flow.schedule("0 3 * * *", tz="Europe/Madrid", params={"source": "sensors.csv"})
vf.serve([flow])
```

`vetflow run etl --param source=other.csv --wait` starts one more from a terminal.

## Why

Running "do this, then these two in parallel, then that" should not require a
scheduler, a webserver, a metadata database and a pool of workers. Airflow and
its successors are platforms you deploy; vetflow is a library you import, like
DuckDB or Polars. State lives in a single SQLite file,
or in Postgres when several machines share it.

Pipelines that call LLMs or agents add three problems classic orchestrators do
not solve well:

1. **They are expensive.** A failure at step 7 must not repeat steps 1 to 6.
2. **They are non-deterministic.** A task can finish and still be wrong.
3. **They are dynamic.** An agent decides at runtime which subtasks to run.

## Next to others

An orchestrator should not be what you wait for. This is what each one takes to run a
flow whose tasks do nothing, so all of it is its own work.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/ptylabs/vetflow/main/docs/images/benchmark-dark.svg">
  <img alt="Time to run 1 task, 20 in a row and 200 in parallel. vetflow on SQLite takes 19, 46 and 62 ms, DBOS on Postgres 17, 55 and 249 ms, and Airflow 1.8, 19 and 15.9 seconds" src="https://raw.githubusercontent.com/ptylabs/vetflow/main/docs/images/benchmark-light.svg">
</picture>

It should not need a machine of its own either.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/ptylabs/vetflow/main/docs/images/resources-dark.svg">
  <img alt="Memory at rest, CPU for 200 tasks and installed size. vetflow on SQLite uses 21 MB, 68 ms and 58 MB, DBOS on Postgres 155 MB, 354 ms and 54 MB, and Airflow 2 GB, 37.2 seconds and 288 MB" src="https://raw.githubusercontent.com/ptylabs/vetflow/main/docs/images/resources-light.svg">
</picture>

DBOS, a library too, is the closest. On Postgres it is a little faster than vetflow with
one task or a chain, and it needs less disk. If your tasks take minutes, any of them is fast enough, and
what they can do matters more.

| | vetflow | DBOS | Temporal | Prefect | Dagster | Airflow |
| --- | :---: | :---: | :---: | :---: | :---: | :---: |
| Works without a server | ✓ | ✓ | | | ✓ | |
| Goes on after a crash where it was | ✓ | ✓ | ✓ | | | ✓ |
| Reuses results while code and inputs are the same | ✓ | | | ✓ | ✓ | |
| Checks a result before others use it | ✓ | | | | ✓ | |
| Asks for a repair when the check fails | ✓ | | | | | |
| Waits for a person | ✓ | ✓ | ✓ | ✓ | | ✓ |
| Limits tokens and cost | ✓ | | | | | |
| Encrypts inputs and results from the start | ✓ | | | | | |
| Ready for many machines | | ✓ | ✓ | ✓ | ✓ | ✓ |
| Packages for dozens of services | | | | ✓ | ✓ | ✓ |
| Years of use in production | | ✓ | ✓ | ✓ | ✓ | ✓ |

A mark means that it comes built in. Most of the rest can be written by hand or turned on,
and [Next to other tools](https://ptylabs.github.io/vetflow/comparison.html) says how, with
links to their documentation and when another one suits you better. The scripts, the
versions and more numbers are in
[benchmarks/](https://github.com/ptylabs/vetflow/tree/main/benchmarks), so you can repeat
them.

## Core ideas

- **Durable and cached.** Every task result is stored under a content hash of
  its code, inputs and config. Crashed runs resume; unchanged work is skipped.
- **Verified, not just finished.** Tasks declare verifiers (schema, assertions,
  an LLM judge, a human). A failed check triggers a policy: retry, repair,
  escalate or abort.
- **Expressive dependencies.** Depend on a task, on its output changing, on a
  condition, or on a task being *verified*. Tasks can spawn subtasks at runtime.
- **Bounded agents.** Budgets for tokens, cost, time and steps. Programs and
  WebAssembly components that only reach the files and hosts they were given. A
  recorded journal, so a run can be repeated without calling anyone.
- **Private by default.** Secrets never reach logs or the store, data is
  encrypted at rest with per-run keys, and a flow does not start when
  one of its tasks says it would send labelled data where it must not go.

A step that calls a model declares how its output is checked and what a
rejection does.

```python
claude = vf.anthropic("claude-haiku-5-5")

@vf.task(
    cache=True,
    verify=[vf.schema(), vf.judge("Is it faithful to the source?", claude, sees=["extract"])],
    on_reject=vf.repair(2),
)
def summarize(extract: list[Doc], feedback: vf.Feedback) -> Summary:
    return write_summary(extract, objections=feedback)
```

## What it is not

- Not a visual workflow builder. Flows are code, plus TOML manifests for
  flows made only of commands.
- Not a distributed cluster. One process on one machine decides, and others can
  [run some of its tasks](docs/workers.md).
- Not tied to Python. The same core is a Rust crate, and tasks can run any
  executable.

## Status

vetflow is in beta. It is ready to be used and to be told what it lacks, and its API and
store format can still change between versions until 1.0. [What a version promises](https://ptylabs.github.io/vetflow/stability.html)
says what stays and for how long, and the
[changelog](https://github.com/ptylabs/vetflow/blob/main/CHANGELOG.md) what is new. Everything described here works today, and the
[roadmap](https://github.com/ptylabs/vetflow/milestones) says what is missing for
1.0. The engine is checked against a [formal model](https://github.com/ptylabs/vetflow/tree/main/spec) and by tests that kill
it at random moments, and [every change](https://github.com/ptylabs/vetflow/blob/main/CONTRIBUTING.md) has to pass them.

If you try it, tell us what got in your way in an
[issue](https://github.com/ptylabs/vetflow/issues). That helps more than anything
else right now.

## Documentation

The guides are published at
[ptylabs.github.io/vetflow](https://ptylabs.github.io/vetflow/), built from
the [docs](https://github.com/ptylabs/vetflow/tree/main/docs) folder. Start with the
[Python quick start](https://ptylabs.github.io/vetflow/quickstart-python.html) or the
[Rust quick start](https://ptylabs.github.io/vetflow/quickstart-rust.html).

- [Coming from Airflow](https://ptylabs.github.io/vetflow/from-airflow.html): what each thing is called here, and how three pipelines do in both.
- [Tasks](https://ptylabs.github.io/vetflow/tasks.html): what a task is and what it can run.
- [Scheduler](https://ptylabs.github.io/vetflow/scheduler.html): how flows are ordered, triggered and resumed.
- [CLI](https://ptylabs.github.io/vetflow/cli.html): inspecting, evaluating, pausing and cancelling runs.
- [Security](https://ptylabs.github.io/vetflow/security.html): secrets, encryption, isolation and audit.
- [Architecture](https://ptylabs.github.io/vetflow/architecture.html): how the core is built, and the roadmap.

## Contributing

Branches, pull requests, commits and versions: see
[CONTRIBUTING.md](https://github.com/ptylabs/vetflow/blob/main/CONTRIBUTING.md).

## License

[MIT](https://github.com/ptylabs/vetflow/blob/main/LICENSE)
