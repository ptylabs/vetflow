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
| Cache, retries with their delay, timeouts | Yes | Yes |
| Resume after a crash | Yes | Yes |
| Daemon with cron schedules | Yes | Not yet |
| Secrets | Yes | Not yet |
| Cooperative cancellation (`ctx.cancel`) | Yes | Not yet |
| Cache invalidated when the task code changes | By hand, with `.version()` | Yes, from a hash of the source |
| Type checks | When an input is read, with `serde` | Inputs and outputs, from the type hints |

Choose Rust when the rest of your program is Rust, when tasks are async and
you want them to run concurrently without a global interpreter lock, or when
you want the daemon in your own binary. Choose Python when your pipeline code
and its libraries are Python. The gaps marked "not yet" are features the
engine already has and the Python API does not expose yet.

Tasks in other languages will run through the process runner, which starts
any executable as a task and talks to it over an authenticated channel, so
one flow can mix Rust, Python and anything else. Until then, the CLI with
`--json` and the SQLite store can be read from any language.
