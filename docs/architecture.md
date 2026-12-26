# Architecture

## Layers

Each layer is usable without the ones above it.

| Layer | Responsibility |
| --- | --- |
| Graph | Tasks, dependencies, validation, topological order |
| Executor | Async execution on tokio, concurrency limits, retries, timeouts |
| Store | Runs, task states and their transition history, outputs, journal; in a SQLite file, or in Postgres |
| Verifiers | Checks and failure policies |
| Runners | `inline`, `process`, then `wasm` and `container` |
| Scheduler | Cron, file and event triggers, backfill |
| Bindings | Python API through PyO3 |
| Security | Secrets, encryption at rest, signatures, runner permissions, data labels |
| CLI and daemon | Inspection, control (pause, cancel, retry), evaluation, terminal UI, `serve` |

## Repository layout

| Folder | Contents |
| --- | --- |
| `crates/vetflow-core` | Graph, executor, store, verifiers, runners, scheduler |
| `crates/vetflow-py` | PyO3 bindings, built with maturin |
| `crates/vetflow-cli` | `vetflow` command as a library and a binary, also run by the Python package |
| `python/vetflow` | Pure Python layer: decorators, typing, helpers |
| `examples/` | Runnable flows used as documentation and smoke tests |
| `docs/` | These documents |

## Key decisions

- **Rust owns the state.** Python only declares tasks and executes `inline`
  bodies. Scheduling, hashing, storage and the journal stay in Rust, so the
  behaviour is identical from both languages.
- **One file of state.** SQLite in WAL mode by default. A store
  [in Postgres](store.md#a-store-in-postgres) has the same tables and is asked with
  the same SQL. The few differences are in one layer under the store, so the executor
  does not know which one it uses. Whoever writes takes the turn of the whole store in both,
  which is what the models in `spec/` count on.
- **A store has one format and is never migrated.** The format number is
  part of the default store's file name, as in `store-v1.db`, so a vetflow
  with a new format starts a new file and an older vetflow on the same
  machine keeps working with its own. A store of another format is refused
  and left untouched. Runs and cache do not move to a new format, which is
  acceptable while the format still changes. Once it settles it will be
  frozen, and any later change will follow a documented upgrade path.
- **Content addressing.** Outputs are stored by hash; a task result is a
  pointer, which makes caching and replay the same mechanism.
- **Process boundary as the polyglot contract.** JSON messages over a
  Noise channel opened by a handshake (`vetflow shim` for programs without an
  SDK); WebAssembly components (WIT interfaces) when sandboxing matters.
- **Transitions are an append-only log.** The current state of a task is its
  last transition; history, previous state and timings come for free, and
  the CLI never needs the running process to answer.
- **Control goes through the store.** Pause, cancel and retry are requests
  written to the store and applied by the run at its next scheduling step,
  so they work the same for embedded runs and the daemon.
- **Private by default.** Secrets are a type that cannot be serialised;
  content is encrypted with a key per run; telemetry carries metadata only.
  See [Security](security.md).
- **Observability through OpenTelemetry**, not a bespoke format.

## Roadmap

1. **Core and daemon**, done in 0.2:
   1. Graph, executor, SQLite store with transition history, resume,
      content cache, pause and cancel.
   2. Daemon as a library (`vetflow::Daemon`, cron triggers) and CLI commands
      (`runs`, `show`, `task`, `logs`, `pause`, `resume`, `cancel`, `retry`).
   3. `process` runner with the handshake, `vetflow shim`, and a TOML manifest
      so `vetflow serve` can schedule flows made of external commands.

   Plus `Secret` and redaction, and the Python bindings.
2. **Verification**, done in 0.3. Verifiers and `retry`, `repair`, `escalate`, `abort`.
   Launch demo: summarise 100 documents with an LLM, crash halfway, resume
   without repeating calls, and repair only the rejected summaries.
   Encryption at rest and hash-chained history.
3. **Dependencies.** Conditional and data dependencies, dynamic tasks, data
   labels.
4. **Agents.** Budgets, journal and replay, `wasm` runner with capabilities
   and egress allowlists.
5. **Operations.** Remote daemon access with roles, per-run tokens, signed
   approvals, triggers, backfill, terminal UI.
