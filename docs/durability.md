# Crashes and resume

A pipeline that runs for an hour will sooner or later be interrupted halfway,
by a deploy, a reboot, an out-of-memory kill or a Ctrl-C. With a plain script
the work done so far is lost, and the next attempt starts from the top.
vetflow keeps the state of every run in the store as it goes, so an
interrupted run can carry on from where it stopped.

## What is written, and when

Every change of state is committed to the store before the next step starts.
When a task starts, its `running` transition is written first. When it
finishes, its output and its `done` transition are written before any task
that depends on it starts. So at any moment the store holds every output that
was finished, and knows which tasks were still running.

That gives a simple rule for an interrupted run. Tasks that were `done` keep
their outputs and are not run again. Tasks that were `running` start again from
their first line, except that the calls they made in a [step](steps.md) are not
made again. Tasks that never started run as usual.

## Continuing a run

From Python, `vf.resume` continues a run with the parameters it started with.

```python
report = vf.resume(flow, "01M9VZDTA1KXPQEB8MFFNXRPR2")
```

From Rust it is `Engine::resume(&flow, run_id)`. A prefix of the run id works
too, as long as it is not ambiguous. Resuming a run that already finished is
an error that says how it ended.

A daemon does this without being asked. `vf.serve` and the Rust `Daemon`
regularly look for unfinished runs of their flows that no process is
executing, and continue them, whether they were left by a crash, by a daemon
that stopped or by a `vf.run` that was killed. In practice, a project served
by a daemon recovers from a crash with no one touching it.

## One process per run

Two processes must never execute the same run at the same time, since both
would run the same tasks. A process that executes a run first reserves it in
the store, and keeps renewing the reservation while it works, every ten
seconds by default.

- When the process ends normally, it frees the run at once.
- When it dies, another process of the same user on the same machine notices and
  can take the run at once. A daemon does so within a second. If a command that the
  process started with `vf.shell` or `vf.process` is still going, it waits instead, so
  that the same command does not run twice at the same time.
- From another machine, another user or another container nobody can tell that it
  died, and neither can they on Windows, so the reservation stays until it expires, 30 seconds after the last renewal
  by default. Until then, `vf.resume` fails with
  `run ... is being executed by another process`, and a daemon waits.

Ctrl-C while `vf.run` or `vf.resume` waits stops waiting straight away, and the run
is free once the program ends, or when its reservation expires if the program goes on.
In Rust, `Engine::lease` changes the length of the reservation.

```rust
let engine = Engine::new(default_store()?).lease(Duration::from_secs(60))
```

A longer reservation tolerates a slower machine, and a shorter one lets
another process take over sooner after a crash.

A process can also lose the run while it is still alive, when it stops for
longer than the reservation, as when the machine goes to sleep. Another
process may have taken the run by then, so every write to the store checks
that the reservation is still its own. The first one that finds it is not
ends that execution with `run ... was taken over by another process`, and the
attempts it had running are left to the new owner, which runs them again.

## Retries after a crash

A crash is not a failure of the task. The attempt that was running when the
process died does not use up one of its retries, and a task that had already
failed twice out of three keeps its last retry when the run is continued.

The exception is a task that seems to be what brings the process down, because it uses
all the memory for instance. When a daemon finds that its process died three times in a row
while the same task ran, the third time counts as a failure, and so do those that follow.
The task then uses its retries and ends as `failed`, instead of taking the daemon and every
other run down with it for ever. An attempt that finished a [step](steps.md) got further than
the ones before, so the count starts again after it. A daemon that was asked to stop does not
count, and neither does a run that you continue by hand.

It does not notice a [verifier](verification.md) that brings the process down.

## When a run cannot go on

Sometimes a daemon finds a run that it cannot continue. The usual reason is that the flow
has changed since, and no longer has a task that the run had already started. Another is a
store that gives an error, as when the disk is full. Trying again all the time would not
help, and could repeat calls that cost money, so the run becomes `stuck` and the daemon goes
on with the others.

```text
$ vetflow show 01MDF2
01MDF2J8Q4T0K6W3N5R7V9X1ZB  shop  report  stuck  started 2026-12-31 19:40:02  duration 12.4s

nobody can go on with this run: invalid flow run 01MDF2J8Q4T0K6W3N5R7V9X1ZB has task `clean`, not in the flow
`vetflow resume` tries again, and `vetflow cancel` ends it
```

Once the cause is gone, `vetflow resume` asks the daemon to try again. A daemon that starts
also tries once, so a flow that gets its task back goes on by itself. `vetflow cancel` works
even when the flow is no longer the one the run began with. `vetflow runs --state stuck`
lists every run like this.

A schedule that waits for its last run to end also waits for a `stuck` one.

A run that no daemon looks at does not become `stuck`. It stays as `running` when the only
daemon of its flow is off, or when no daemon has that flow any more.

## Stopping a daemon

When a daemon is asked to stop, with Ctrl-C, SIGTERM or the supervisor, it
starts no new task and gives the running ones up to ten seconds to finish.
Tasks still running after that are stopped and run again from the start when
the run continues. The daemon then frees its runs, so the next process can
take them at once without waiting for the reservation to expire.
`Daemon::grace` changes the ten seconds in Rust.

## Tasks that are safe to repeat

All of this relies on one property of the tasks. A task that was running when
the process died runs again from the start, so running it twice must give the
same result as running it once. Reading is always safe, and a slow or expensive
call can go in a [step](steps.md) so that its answer is kept. For writes, the
usual ways are

- an upsert keyed by something stable, such as the date or the record's id,
  instead of a plain insert
- deleting what this run wrote before writing it again, inside one
  transaction
- writing a file under a temporary name and renaming it when complete, so a
  half-written file is never mistaken for a finished one
- for an email or a payment, recording that it was sent in the same place
  that is checked before sending

The same property makes retries safe, as [Failures and retries](failures.md)
explains.

## A crash, step by step

The newsroom experiment that tested vetflow killed a run with `SIGKILL` while
it waited for a language model. The supervisor's daemon took the run over
27 seconds later, when the reservation expired. The task that had finished
before the kill was not run again, the task that was running started over,
and the crash did not count against its retries. Its history, shortened,
reads like this.

```text
facts            done     attempt 1
write_and_check  running  attempt 1   <- killed here
write_and_check  running  attempt 2   <- 27 s later, in the daemon
write_and_check  done     attempt 4
publish          done     attempt 1
```
