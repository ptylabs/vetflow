# Architecture

## Layers

Each layer is usable without the ones above it.

| Layer | Responsibility |
| --- | --- |
| Graph | Tasks, dependencies, validation, topological order |
| Executor | Async execution on tokio, concurrency limits, retries, timeouts |
| Store | Runs, task states, outputs, journal; SQLite first, Postgres later |
| Verifiers | Checks and failure policies |
| Runners | `inline`, `process`, then `wasm` and `container` |
| Scheduler | Cron, file and event triggers, backfill |
| Bindings | Python API through PyO3 |
| CLI and daemon | `run`, `resume`, `status`, `logs`, `replay`, `serve` |

## Repository layout

| Folder | Contents |
| --- | --- |
| `crates/vetflow-core` | Graph, executor, store, verifiers, runners, scheduler |
| `crates/vetflow-py` | PyO3 bindings, built with maturin |
| `python/vetflow` | Pure Python layer: decorators, typing, helpers |
| `examples/` | Runnable flows used as documentation and smoke tests |
| `docs/` | These documents |

The CLI and daemon will become their own crate once they exist.

## Key decisions

- **Rust owns the state.** Python only declares tasks and executes `inline`
  bodies. Scheduling, hashing, storage and the journal stay in Rust, so the
  behaviour is identical from both languages.
- **One file of state.** SQLite in WAL mode by default. The store is a trait,
  so Postgres can be added without touching the executor.
- **Content addressing.** Outputs are stored by hash; a task result is a
  pointer, which makes caching and replay the same mechanism.
- **Process boundary as the polyglot contract.** JSON over stdin and stdout
  first; WebAssembly components (WIT interfaces) when sandboxing matters.
- **Observability through OpenTelemetry**, not a bespoke format.

## Roadmap

1. **Core.** Graph, executor, SQLite store, resume, content cache, Python
   bindings, `process` runner, minimal CLI.
2. **Verification.** Verifiers and `retry`, `repair`, `escalate`, `abort`.
   Launch demo: summarise 100 documents with an LLM, crash halfway, resume
   without repeating calls, and repair only the rejected summaries.
3. **Dependencies.** Conditional and data dependencies, dynamic tasks.
4. **Agents.** Budgets, journal and replay, `wasm` runner.
5. **Operations.** Daemon, triggers, backfill, a light web UI.
