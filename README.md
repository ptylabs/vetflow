# vetflow

Durable, verifiable task orchestration. Rust core, Python API, no server.

> **Status:** early. The Rust core (graph, executor, SQLite store, resume,
> cache, pause and cancel) works, and the CLI can inspect and control runs
> (`runs`, `show`, `task`, `pause`, `resume`, `cancel`, `retry`). The daemon exists as
> a Rust library with cron schedules, but not yet as `vetflow serve`, and the
> Python API does not exist yet. These documents describe what vetflow is
> meant to become.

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

vf.run(publish, url="https://example.com", store="runs.db")
```

## What it is not

- Not a visual workflow builder. Flows are code.
- Not a distributed cluster. One process, one machine, first.
- Not tied to Python. The same core is a Rust crate, and tasks can run any
  executable.

## Documentation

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
