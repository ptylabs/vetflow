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

## See it work first

The quickest way to see all of this is a demo that summarises a hundred public
documents with a language model, checks every summary, dies halfway and
carries on. It plays back saved answers of a real model, so it needs no key
and costs nothing. [A hundred summaries](demo.md) walks through it.

## How this book is organised

- **Getting started** builds a first flow in Python or in Rust, and helps you
  choose between them.
- **Building blocks** explains each piece of vetflow on its own, what it does
  and how to use it.
- **Building an ETL** is a guide to writing a pipeline that survives failing
  sources, large files, crashes and repeated runs, with a complete example.
- **Design and roadmap** describes what is designed and not built yet, and the
  decisions behind the architecture.

Everything outside the last part works in the current release.

## Status

vetflow is at an early stage, in version 0.2. The engine, the cache, resume,
retries, pause, cancel, task logs, schedules, the daemon, secrets, the
supervisor, the Python API, the CLI, process tasks from Rust and flows of
commands in TOML manifests work today. The main branch also has verifiers,
approval by people, a hash-chained history and encryption at rest, which come
with the next release. Budgets for agents and conditional dependencies are
designed but not built yet. The API and the store format can change between versions until 1.0.

The code, the issues and the roadmap are on
[GitHub](https://github.com/ptylabs/vetflow).
