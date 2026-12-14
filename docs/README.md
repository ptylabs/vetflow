# vetflow

vetflow runs flows of tasks with their state in one SQLite file. There is no
server, scheduler or worker pool to deploy. You import it like a library, in
Python or in Rust, and your program runs the flow.

Every state change is written to the store before the next step starts. That
gives you three things a script does not have.

- **Nothing runs twice by accident.** A task marked as cached keeps its output
  under a hash of its code, inputs and parameters, and a later run with the
  same ones reuses it.
- **A crash is not the end of the run.** A run that stops halfway resumes
  where it stopped, and the tasks that had finished keep their outputs.
- **You can see and steer what happened.** The `vetflow` command lists runs,
  shows every task with its states and timings, and pauses, cancels or retries
  them from another terminal while they run.

vetflow is aimed at pipelines that are slow, expensive or flaky, such as ETL
jobs, scrapers and chains of calls to language models. Agent features are
opt-in per task, and a flow can be plain code from start to end.

## Where to start

- [Python quick start](quickstart-python.md) or
  [Rust quick start](quickstart-rust.md). Both are first-class, and
  [Rust or Python](rust-or-python.md) helps you choose.
- [Tasks](tasks.md) and [Scheduler](scheduler.md) for how tasks and flows
  behave, and [CLI](cli.md) for the command line.

## Status

vetflow is at an early stage, in version 0.0.x. The engine, the cache, resume,
pause, cancel, retry, the Python API and the CLI work today. Verifiers,
budgets for agents, conditional dependencies, external process runners and
encryption at rest are designed but not built yet. The pages on tasks,
scheduler, CLI and security describe both, and say which parts are still to
come. The API and the store format can change between versions until 1.0.

The code, the issues and the roadmap are on
[GitHub](https://github.com/ptylabs/vetflow).
