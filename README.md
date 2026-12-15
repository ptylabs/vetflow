# vetflow

Durable, verifiable task orchestration for Rust and Python, with no server.

> **Status:** early, version 0.2. The core works from Rust and from Python,
> with the cache, retries, resume after a crash, pause and cancel, task logs,
> cron schedules with the daemon, and `vetflow supervise` to keep the projects
> of a machine running. Any program can be a task through the `process`
> runner, and flows made only of commands are TOML manifests that
> `vetflow serve` runs. Verifiers, budgets and the other ideas below are
> still to come, and the docs mark what is only designed.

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
folder, much like `docker ps`. A full example is in [examples/etl.py](examples/etl.py).

Install it with `pip install vetflow`, which brings the `vetflow` command
too, or with `cargo add vetflow` in a Rust project and
`cargo install vetflow-cli` for the command.

## Why

Running "do this, then these two in parallel, then that" should not require a
scheduler, a webserver, a metadata database and a pool of workers. Airflow and
its successors are platforms you deploy; vetflow is a library you import, like
DuckDB or Polars. State lives in a single SQLite file.

Pipelines that call LLMs or agents add three problems classic orchestrators do
not solve well:

1. **They are expensive.** A failure at step 7 must not repeat steps 1 to 6.
2. **They are non-deterministic.** A task can finish and still be wrong.
3. **They are dynamic.** An agent decides at runtime which subtasks to run.

## Core ideas

- **Durable and cached.** Every task result is stored under a content hash of
  its code, inputs and config. Crashed runs resume; unchanged work is skipped.
- **Verified, not just finished.** Tasks declare verifiers (schema, assertions,
  an LLM judge, a human). A failed check triggers a policy: retry, repair,
  escalate or abort.
- **Expressive dependencies.** Depend on a task, on its output changing, on a
  condition, or on a task being *verified*. Tasks can spawn subtasks at runtime.
- **Bounded agents.** Budgets for tokens, cost, time and steps; sandboxed
  runners; a recorded journal to replay any run exactly.
- **Private by default.** Secrets never reach logs or the store, data is
  encrypted at rest with per-run keys, and labelled data cannot leave where
  it is allowed to go.

Where the API is going, with verifiers, budgets and conditions:

```python
import vetflow as vf

@vf.task(cache=True, retries=3)
def extract(url: str) -> list[Doc]: ...

@vf.task(
    verify=[vf.schema(Summary), vf.judge("Is it faithful to the source?")],
    on_fail=vf.repair(max_attempts=2),
    budget=vf.Budget(usd=0.50),
)
def summarize(docs: list[Doc]) -> Summary: ...

@vf.task(depends_on=vf.when(summarize.verified))
def publish(summary: Summary): ...

vf.run(publish, url="https://example.com")
```

## What it is not

- Not a visual workflow builder. Flows are code, plus TOML manifests for
  flows made only of commands.
- Not a distributed cluster. One process, one machine, first.
- Not tied to Python. The same core is a Rust crate, and tasks can run any
  executable.

## Documentation

The guides are published at
[ptylabs.github.io/vetflow](https://ptylabs.github.io/vetflow/), built from
the [docs](docs/) folder. Start with the
[Python quick start](docs/quickstart-python.md) or the
[Rust quick start](docs/quickstart-rust.md).

- [Tasks](docs/tasks.md): what a task is and what it can run.
- [Scheduler](docs/scheduler.md): how flows are ordered, triggered and resumed.
- [CLI](docs/cli.md): inspecting, evaluating, pausing and cancelling runs.
- [Security](docs/security.md): secrets, encryption, isolation and audit.
- [Architecture](docs/architecture.md): how the core is built, and the roadmap.

## Contributing

Branches, pull requests, commits and versions: see
[CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)
