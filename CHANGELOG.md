# Changelog

What changed in each version for the people who use vetflow. What needs a change in
your code or leaves a store behind comes first. [What a version promises](docs/stability.md)
says when that can happen.

## Unreleased

New:

- `vf.preview(flow)` runs a flow up to its calls and shows what each one would send, before
  anything is sent or paid for. `go_on` makes those calls and stops before the next ones,
  and `finish` runs the rest. In Rust it is `Engine::preview`. [Seeing the calls before they
  are made](docs/preview.md) has an example.
- `vf.trial(flow, task)` runs a task again in earlier runs, with the code it has now, and says
  in which ones its output got better and in which worse. It stops at the budget it is given,
  and the tasks that come after do not run unless you ask. In Rust it is `Engine::trial`.
  [Trying a change on earlier runs](docs/trial.md) has an example.

## 0.9.0, 2027-01-01

This version has a new store format, 9, so it starts an empty `store-v9.db` next to the
old file, which stays as it was.

New:

- `vf.shell("dump", "pg_dump shop > shop.sql")` makes a task out of a shell command, and so
  does `Task::shell` in Rust. What it prints is the output, and an exit status other than
  0 fails the attempt. It runs with the shell of the system, and the log begins with
  which one it was, the folder and the command.
- A run that a daemon cannot continue, because its flow has changed for instance, is now
  `stuck`, and `vetflow show` says why. Before, it looked as if it were running for ever.
  `vetflow resume` tries again without a restart of the daemon, and `vetflow cancel` ends it.
- `vf.wait_until(find_file, every=30, timeout=timedelta(hours=6))` makes a task that calls
  a function until it finds something, and so does `Task::wait_until` in Rust. Meanwhile
  it is `waiting`, takes no place of the flow and no process has to hold the run, and
  the time that is left goes on after a restart.
- `timeout` and `retry_delay` of a task also take a `timedelta`, as the other lengths of
  time already did.
- The function of `vf.when` can read the parameters of the run, so a task can run only on
  Mondays or only in production.
- `vf.usual(len, within=0.4)` rejects an output when a number in it is far from what it was
  in earlier runs, such as a count of rows that drops by half, and so does `Task::usual` in
  Rust. A check can look at earlier outputs by itself with `earlier=`, and a verifier in
  Rust with `check.earlier`. [Comparing with earlier
  runs](docs/verification.md#comparing-with-earlier-runs) explains which ones count.
- A flow can say how often it has to succeed, with `succeeds_every`, and how long a run may
  take, with `takes_at_most`. When that does not hold, the daemon calls `on_late` once, and
  again when it is over. [Hearing about a run](docs/hooks.md) has the details. They are
  methods of `Flow` in Rust and work in manifests too.
- `vetflow status` has a line for each flow, with those that need attention first. It says
  what failed and why, what waits for someone, what is late, and also what should have run
  while no process was there to run it. `vetflow ui` opens with the same, `--json` and
  `--host` work, and in Rust it is `Store::status`.
- `vetflow schedules` counts the times that a schedule started no run because one was still
  going, which only the log of the daemon said.
- `vetflow --host prod pull 01M9WETP` brings a finished run from another machine with its
  params, outputs, logs and steps, to read it, verify it and replay it with the code you are
  fixing. `vetflow pack` and `vetflow unpack` do the same with a file that only one person
  can read. [Taking a run to your machine](docs/pull.md) says what travels and how.
- `vetflow remote trust <name> <key>` makes the signatures of someone count without letting
  them in.
- [Coming from Airflow](docs/from-airflow.md) is a new chapter for people who have DAGs. It
  says how to do here what each of them achieves, and what has no equal.
- When a process dies, another one on the same machine goes on with its runs at once.
  Before, it waited up to 30 seconds for their reservation to expire. Between machines,
  users and containers, and on Windows, it still does.

Changed:

- The function of a step receives its request, so `ctx.step("plan", ask, request=city)` is
  enough, and what is stored is what was sent. In Python a function without arguments is
  refused next to `request=`, so `lambda: ask(city)` has to be `ask`. In Rust the closure
  takes one more argument, before the other, so `|_|` has to be `|city, _|`.
- In Rust the function of `Task::when` also gets the parameters of the run, after the
  inputs, so `|inputs|` has to be `|inputs, _|`.
- A verifier that takes more than ten minutes is an error of the attempt. Before, one that
  never answered held the run for ever. `timeout=` in `vf.check` and `vf.judge` gives another
  limit, and so does `Task::verify_within` in Rust.
- A task whose process dies three times in a row while it runs uses its retries and ends as
  `failed`, when a daemon continues the run. Before, a task that brought the process down
  did so for ever. An attempt that finished a step starts the count again.

Fixed:

- A task that was due for another try while the flow had no free place used processor
  time until there was one.
- A daemon took a paused run again and again when an event that it waited for had come.
- A program that wrote something other than UTF-8 lost the rest of its log, and could
  be stopped by its next line.
- A task with a worker (`on`) and a pool that limits how often tasks start used up those
  starts while it waited for a worker, and held back the other tasks of the pool.
- A task that failed at the very moment someone cancelled it could be tried again, also
  when the whole run was cancelled.

## 0.8.1, 2026-12-27

Faster:

- `Engine::run` and `vf.run` open the store once, so a short run takes three quarters of
  the time on a disk.
- `prune` takes 2.5 seconds to delete half of 100,000 runs. It took six for half of
  4,000, and longer than in proportion for more, while nothing else could write.
- `verify` reads only the run it checks, so `verify --all` no longer slows down as the
  store grows.
- A store in Postgres does three times as many short runs in the same time. Changes travel
  to the server together, and the runs of a process share up to four open connections.

## 0.8.0, 2026-12-26

This version has a new store format, 8, so it starts an empty `store-v8.db` next to the
old file, which stays as it was.

These may need a change in your code.

- `ps --json` calls the next start of a project `next_run` and no longer
  `next_schedule`, and `export --json` calls the id of a run `run` and no longer `id`.
- `vf.run` takes the flow only by position, and a run parameter cannot be called `store`.
- In Rust, more public types are `non_exhaustive`, so they are built with their
  functions and a `match` on them needs a last arm. `StoreError` no longer shows the
  error of the database.
- Machines that use `--host`, or workers, need this version on both sides.

New:

- A store can be in [Postgres](docs/store.md), so that several machines share it.
- Approvals, rejections and other requests are
  [signed by the person who makes them](docs/cli.md#checking-that-a-history-was-not-changed),
  and the end of each run by whoever ran it.
- `vetflow workers` lists the [machines that run tasks](docs/workers.md) and retires one,
  and the server can say which tasks each of them may take.
- Programs run as tasks on Windows too, and [their protocol](docs/protocol.md) is
  documented, so that a program in any language can write to the log and make steps.
- A WebAssembly component can [make requests](docs/design/runners.md#webassembly-components)
  to the hosts on a list and to no other, on every system, and
  [steps](docs/steps.md#in-a-webassembly-component), so that a retry does not repeat them.
- `vf.Fatal` fails a task without another attempt, and a program can say the same.
- `vf.StoreError` and `vf.RunBusy`, for what used to be a `RuntimeError` without a name.
- A [JSON Schema of the manifests](docs/manifests.md), so that editors complete them.
- A page with [every field of `--json`](docs/json.md) and the exit codes.

Faster:

- What happens at the same moment is stored together. On a disk, a flow with 500 tasks
  in a row takes a third of the time, and one with 500 independent tasks a sixth.

Fixed:

- A task with `any_failed` after a mapped task could run when every instance had
  succeeded.
- A daemon goes on when its store is busy for a moment.
- The command line no longer runs out of stack on Windows.
- With `Workers::silence` under five seconds, a worker with nothing to say was taken for
  lost.

## 0.7.1, 2026-12-26

- A daemon no longer gives up a run whose store was busy. It goes on with it later.

## 0.7.0, 2026-12-26

New store format, 7.

- [Tasks that run on another machine](docs/workers.md), as an experiment, and
  `vetflow --host` to [use the store of another machine](docs/remote.md).
- Pools, which limit [how many tasks use something at once](docs/scheduler.md) and how
  often.
- Events and changed files that start a flow, and tasks that wait for an event.
- Schedules that start once, at intervals or after the runs of another flow, and that end.
- `vetflow top`, `ui`, `graph`, `timeline`, `stats` and `export`.
- [Metrics for Prometheus](docs/metrics.md) and [traces for OpenTelemetry](docs/traces.md).
- `vf.process` and `vf.wasm`, for [tasks in other languages](docs/programs.md).
- Wheels for Linux on ARM.

## 0.6.0, 2026-12-26

New store format, 6.

- [Budgets](docs/budgets.md) of tokens, cost, time and steps.
- [Running a run again](docs/replay.md) with its recorded answers.
- Limits on the [files and hosts that a program can reach](docs/design/runners.md), on
  Linux, and tasks that are WebAssembly components.
- Backfills, `vetflow run`, and [hooks](docs/hooks.md) when a run ends.

## 0.5.0, 2026-12-24

New store format, 5.

- `ctx.step` keeps the answers of the calls that a task makes, so that
  [a retry does not repeat them](docs/steps.md).
- Fixed `prune`, which failed on any run with verdicts.

## 0.4.0, 2026-12-23

New store format, 4.

- Tasks that run [once per element of a list](docs/tasks.md), tasks added while a flow
  runs, and flows as tasks of another flow.
- [Conditions](docs/conditions.md), such as `vf.when`, `vf.changed` and `vf.any_of`.
- [Labels](docs/labels.md) that say where the data of a task may go.
- A flow whose tasks cannot read each other is refused before it runs.

## 0.3.1, 2026-12-22

- Secrets from the keyring of the system.
- `vetflow show` marks the outputs that came from the cache.

## 0.3.0, 2026-12-21

New store format, 3.

- [Verifiers](docs/verification.md), which are functions, schemas, language models or
  people.
- A history that [shows if someone changed it](docs/security.md), and content encrypted
  with a key for each run.

## 0.2.0, 2026-12-16

New store format, 2.

- Tasks that are other programs, the log of each task, and flows in TOML with
  `vetflow serve`.
- `async` tasks, tasks that run after a failure, and `vetflow prune`.

## 0.1.0 and 0.1.1, December 2026

- The first versions with a cache, retries, resume after a crash, schedules, the
  command line and the supervisor.
