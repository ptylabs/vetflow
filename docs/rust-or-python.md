# Rust or Python

vetflow is a Rust library first. The engine, the store, the scheduler and the
CLI are Rust, and a Rust program uses them directly with `cargo add vetflow`,
with no Python involved. The Python package is a layer on top of the same
engine, for the many people who write their pipelines in Python. Neither is
a wrapper around the other's runtime, and a run started from one can be
inspected, controlled and resumed with the same CLI and store.

Both are meant to be complete. Today each has a few things the other lacks.

| | Rust | Python |
| --- | --- | --- |
| Flows, dependencies, parallel tasks | Yes | Yes |
| One instance of a task per element of a list | `Task::map` | `map` on the task |
| Tasks added while the run goes on | `ctx.spawn` and `Task::spawned` | `ctx.spawn` and `spawned_by` |
| A flow as a task of another | `Task::flow` | `as_task` on the flow |
| Tasks that run only [under a condition](conditions.md) | `when`, `after_any`, `after_changed`, `after_verified` | `vf.when`, `vf.any_of`, `vf.changed`, `vf.verified` |
| Cache, retries with their delay, timeouts | Yes | Yes |
| [Pools](tasks.md#limits-shared-between-runs) shared between runs | `Task::pool`, `ctx.turn` and `check.turn` | `pool` on a task or a judge, with `vf.pool`, `ctx.turn` and `ctx.turn_async` |
| Errors that are [not worth a retry](failures.md#retries), or say when to try again | `TaskError::fatal` and `retry_after` | `vf.Fatal` and `vf.RetryAfter` |
| Resume after a crash | Yes | Yes |
| A store [in Postgres](store.md#a-store-in-postgres) | With the `postgres` feature | Yes |
| [Calls that a retry does not repeat](steps.md) | `ctx.step` | `ctx.step` and `ctx.step_async` |
| [Budgets](budgets.md) for tokens, cost, time and steps | `Task::budget` and `Flow::budget` | `budget` on the task and the flow, with `vf.budget` |
| [Seeing the calls before they are made](preview.md) | `Engine::preview` | `vf.preview` |
| [Running a run again](replay.md) with its recorded answers | `Engine::replay` | `vf.replay` |
| [Taking a run](pull.md) to another machine | `Store::pack` and `Store::unpack` | `vetflow pull`, `pack` and `unpack`, which come with the package |
| Daemon with cron schedules | Yes | Yes, `vf.serve` |
| Starting a run of a served flow | `Store::start` or `vetflow run` | `vetflow run`, which comes with the package |
| [Metrics](metrics.md) for Prometheus | `Daemon::metrics` | `metrics` of `vf.serve` |
| [Traces](traces.md) for OpenTelemetry | With the `telemetry` feature | Yes |
| [Schedules without a cron](scheduler.md#schedules-without-a-cron) | `Schedule::at`, `every`, `every_after_end` and `after`, with `ctx.output_of` | `at`, `every` and `after` of `flow.schedule`, with `vf.after` and `ctx.output_of` |
| Tasks that [wait for an event](tasks.md#waiting-for-an-event) | `Task::wait_for` with `WaitFor` | `vf.wait_for` |
| Tasks that [wait until something is ready](tasks.md#waiting-until-something-is-ready) | `Task::wait_until` with `WaitUntil` | `vf.wait_until` |
| Runs that [an event](scheduler.md#runs-that-an-event-starts) starts | `Schedule::on_event` and `Store::send_event` | `event` of `flow.schedule` and `vf.send_event` |
| Runs that [a file](scheduler.md#runs-that-a-file-starts) starts | `Schedule::on_change` | `files` of `flow.schedule` |
| [Schedules that end](scheduler.md#schedules-that-end) | `until`, `max_runs`, `until_succeeded` and `ctx.end_schedule` | The same |
| [Backfills](scheduler.md#backfills) over past dates | `Engine::backfill` | `vf.backfill` |
| [Hooks](hooks.md) when a run ends or waits for a person | `Flow::on_success`, `Flow::on_failure` and `Flow::on_waiting` | The same options on the flow, and `vf.webhook` |
| [Hearing that a flow is late](hooks.md#a-flow-that-did-not-run-or-takes-too-long) | `Flow::succeeds_every`, `Flow::takes_at_most` and `Flow::on_late` | The same options on the flow |
| Secrets from the environment, a file or the OS keyring | Yes | Yes |
| [Labels on data](labels.md) and policies on where it may go | `labels`, `removes`, `sends_to`, `Flow::policy` | The same options on the task, `policies` with `vf.deny` |
| Task logs | `ctx.log` | `vf.log` |
| [Shell commands](tasks.md#a-shell-command) as tasks | `Task::shell` | `vf.shell` |
| Programs as tasks, with the `process` runner | `Task::process` | [`vf.process`](programs.md), behind `vetflow shim` |
| [Tasks on another machine](workers.md) | `Task::on`, `Daemon::workers` and `Worker` | `on` on the task, `workers` of `vf.serve` and `vf.work` |
| [List of workers](workers.md#which-machines-there-are) | `Store::workers`, `retire_worker` and `return_worker` | `vetflow workers` |
| Limits on the files and the network of a program | `Process::allow` | `vf.allow` |
| WebAssembly components as tasks | `Task::wasm`, with the `wasm` feature | [`vf.wasm`](programs.md) |
| A long function that [stops early](tasks.md#stopping-a-long-function) once it is cancelled | `ctx.cancel` | `ctx.cancelled` |
| Verifiers and reject policies | Yes | Yes, with `vf.check`, `vf.schema` and `vf.judge` |
| Approval by a person, and escalation of rejections | `.approve(by)`, `OnReject::Escalate` | `vf.approve`, `vf.escalate` |
| [Trying a change on earlier runs](trial.md) | `Engine::trial` | `vf.trial` |
| [Comparing an output with earlier runs](verification.md#comparing-with-earlier-runs) | `Task::usual` with `Usual`, and `check.earlier` | `vf.usual`, and `earlier` of `vf.check` |
| Language model judges | Any verifier with your own client, which makes its call in `check.step` | `vf.judge`, for Anthropic and OpenAI-compatible servers |
| Cache invalidated when the task code changes | By hand, with `.version()` | Yes, from a hash of the source |
| Type checks while a flow runs | When an input is read, with `serde` | Inputs and outputs, from the type hints |
| Type checks before it runs | `Task::returns` and `Task::reads` | From the type hints |
| [How every flow is doing](cli.md#how-everything-is-doing) now | `Store::status` | `vetflow status`, which comes with the package |
| [Statistics](cli.md#how-a-flow-does-over-time) over many runs | `Store::stats` | `vetflow stats`, which comes with the package |
| Checking that a history was not changed | `Store::verify` | `vetflow verify`, which comes with the package |
| Destroying the content of a run | `Store::shred` | `vetflow shred`, which comes with the package |

Choose Rust when the rest of your program is Rust, or when tasks are async and
you want them to run concurrently without a global interpreter lock. Choose
Python when your pipeline code and its libraries are Python.

The two do not have to grow the same way, though. Whatever decides how a run
behaves, such as states, the cache, retries, verifiers and their policies,
lives in the Rust engine, so both APIs share it. Integrations with outside
services are a different matter. When a service's own library is Python, as
with model providers, the integration is written in Python on top of the
engine instead of being rebuilt in Rust. A Rust program gets the same
behaviour by plugging its own client into the same engine interface.

[Tasks in other languages](programs.md) run through the process runner, which starts
any executable as a task and talks to it over an authenticated channel, so one flow can mix Rust, Python and anything else. Besides, the CLI
with `--json` and the SQLite store can be read from any language.
