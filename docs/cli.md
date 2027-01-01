# Watching and steering runs

One command, `vetflow`, inspects and controls runs. It comes with
`pip install vetflow`, and with `cargo install vetflow-cli` for Rust. It is
meant for people at a terminal as much as for scripts, CI and agents, and
every command accepts `--json`.

It works while a run executes in another process, embedded or in a daemon.
It reads the store directly, since SQLite lets readers in while a run writes,
and control actions are written to the store as requests that the running
process applies at once. On Linux and macOS the command wakes that process,
which takes a few milliseconds, and on Windows, or if the wake-up is lost, the
process finds the request within a quarter of a second.

To use it on the store of another machine, see [From another machine](remote.md).

## How everything is doing

```sh
vetflow status
```

```text
today  41 runs, 39 succeeded, 1 failed, 1 not finished

FLOW            LAST RUN   STARTED  RUNS                  NEXT   ATTENTION
news/summaries  waiting    09:12    3 ok, 1 not finished  -      01MAQZ7T4N2C publish waits for approval by the editors
shop/prices     failed     07:00    1 failed              13:00  01MAQR3B8K5D load failed: ConnectionError: connection refused
weather/report  succeeded  12:00    36 ok                 12:10
```

`status` has a line for each flow and starts with those that need someone. RUNS
counts the runs created today, or in the time that `--since 7d` gives, and the other
columns have the newest run and when a schedule starts the next one. A flow needs
attention when

- its newest run that ended failed
- a run is stuck, is paused, or waits for a person or an event
- a run did not end and the process that had it is gone
- a schedule should have started a run and no process has the flow
- it has not succeeded for longer than its `succeeds_every`, or a run takes longer than
  its `takes_at_most`, as [Hearing about a run](hooks.md) explains

The id next to the reason is the one to give to `vetflow show`. Without the key of the
store everything is there but the reasons.

Flows that have not run today are listed when some process has them, when they have a
schedule or when they need attention, and a last line counts the others. A flow that was
removed from the code is not expected to run any more, which `status` knows because a
running process has other flows of the same project and not that one.

`vetflow ui` opens with the same on [a web page](#on-a-web-page).

## Starting a run

```sh
vetflow flows
vetflow run report --param day=2026-12-01 --wait
vetflow run report --params '{"day": "2026-12-01", "top": 10}'
```

`flows` lists the flows that some running process serves, with `vf.serve`, a
Rust daemon or `vetflow serve`, and when the next schedule of each one fires.
`run` starts one of them now. The command only writes the run to the store, and
the process that serves the flow executes it, within a second unless it is
already at its limit of runs. When no process serves the flow the command says
so and starts nothing.

`--param` gives one parameter as text and can be repeated. `--params` takes them
all as a JSON object, for numbers, lists and the like. With both, the ones given
on their own win.

A flow that has a run that has not finished does not get another one, and the
command names the one that is in the way. `--alongside` starts it anyway. A
schedule sees a run started this way like any other, so what its `on_overlap`
says applies to it too.

With `--wait` the command follows the run as `watch` does and exits with an error
when the run fails, so a script or a CI job can depend on it.

## Running a flow over past dates

```sh
vetflow backfill sales --from 2026-11-01 --to 2026-11-30 --tz Europe/Madrid
```

It starts one run per day, or per `--every 6h`, and prints how each one ended.
Like `vetflow run`, it needs a process that serves the flow, which is the one
that executes the runs. Each run gets the parameters `interval_start` and
`interval_end`, besides those of `--param` and `--params`.

Days that already have a succeeded run are left out unless `--force` is given,
so after a Ctrl-C or a failure the same command goes on with what is missing.
`--parallel` sets how many runs execute at once, one by default. The command
ends with an error when some run did not succeed. A run that waits for a
person counts as one of those, and does not hold the others.

[Schedules and the daemon](scheduler.md#backfills) explains what counts as done.

## Finding a run

```sh
vetflow runs
vetflow runs --project weather --flow report --limit 50
vetflow runs --state failed --since 2d
```

```text
RUN                         PROJECT  FLOW  STATE      STARTED
01M9WETP3WQCHG77GEWZ7BTWYS  vetflow  etl   succeeded  2026-12-15 09:59:10
```

`runs` lists the newest twenty runs, newest first, and filters by project and
by flow. `--state` keeps the runs in one state, `running`, `paused`,
`waiting`, `stuck`, `succeeded`, `failed` or `cancelled`, and `--since` the runs created in the
last `45s`, `30m`, `6h`, `2d` or `1w`. The filters combine, and `--limit`
counts only the runs that pass them, so `--state failed --limit 1` is the
latest failure however many runs came after it. A run that succeeded although
some instances of a [mapped task](tasks.md#one-task-per-element-of-a-list)
failed is listed as `succeeded (2 failed)`. Its state is still `succeeded`, for
`--state` as well, and `--json` gives the number apart as `tolerated_failures`.

A run id is a ULID, which sorts by time. Every command that takes a run also
takes a prefix of its id, as in git, as long as only one run starts with it. A
task is named `<run>/<task>`, as in `01M9WETP/peak`.

The commands read the store given with `--store`, or `VETFLOW_STORE` when it
is set, or the default store of the user, so they work from any folder.
[Projects and the store](store.md) says where that is.

## What happened in a run

```sh
vetflow show 01M9WETP
```

```text
01M9WETP3WQCHG77GEWZ7BTWYS  vetflow  etl  succeeded  started 2026-12-15 09:59:10  duration 303ms

TASK     STATE  PREV     ATTEMPT  STARTED              DURATION
extract  done   running  1        2026-12-15 09:59:10  301ms
total    done   running  1        2026-12-15 09:59:10  0ms
peak     done   running  1        2026-12-15 09:59:10  1ms
load     done   running  1        2026-12-15 09:59:10  0ms
```

`show` lists the tasks of a run with their state, the state before it, the
attempt number, when they started and how long their last attempt took. Under
the table it gives the reason for each failed, cancelled or skipped task, such
as the error of its last attempt, and for each output a verifier rejected, with the
attempt and the feedback. When some output came from the cache, a CACHE column
says `hit` for the tasks that did not have to run, which is `cached` in
`--json`. When a task handles [labelled data](labels.md), a LABELS column says
which labels, and a WORKER column says which
[other machine](workers.md) ran a task. When the verifiers or the [steps](steps.md) of a task recorded
what they used, `show` also gives the tokens and the cost for each task and for
the whole run, rejected attempts included. A call that a task makes outside a
step is not counted, since vetflow does not see it. When a task or the flow has
a [budget](budgets.md), `show` says how much of it was used and how much is
left. `task` shows the full
history of one task and its stored output, with the time of its last attempt
and the total since the first one, retries and their waits included. `--json`
gives both as `attempt_ms` and `duration_ms`. When the task made calls in
steps, `task` lists them with the attempt, the time each one took and what it
used, and `--json` has their requests and answers too. When the task has
verifiers or waits for a person, `task` also lists every verdict, with the
attempt, who gave it, whether it passed and the feedback of a rejection.

A task that runs once per element of a list, or that other tasks spawn, is
followed by its instances, named like `fetch[3]`, and any command that takes a task takes one of them.
Under the table, `show` says how many there are and how many succeeded. When
there are more than twenty it lists only those that are running, failed or
wait for something, and `--all` lists every one. `--json` always has them all.

```sh
vetflow task 01M9WETP/peak
vetflow task "01M9WETP/fetch[3]"
```

The quotes keep the shell from reading the brackets as a pattern.

For an instance that another task spawned, `task` also shows what it was
spawned with, and `--json` has it as `input`. While a plan waits for approval,
that is how to see what each of its steps would do. The instances that a
rejected plan leaves behind are listed as `skipped` and do not count.

```text
01M9WETP3WQCHG77GEWZ7BTWYS/peak  done  attempt 1  took 1ms  total 1ms

AT                   ATTEMPT  STATE    ACTOR      REASON
2026-12-15 09:59:10  0        pending  scheduler
2026-12-15 09:59:10  1        running  scheduler
2026-12-15 09:59:10  1        done     scheduler

output
{
  "sensor": "b",
  "value": 42.0
}
```

Each entry of the history has its time, the attempt, the new state, who
caused it and why. The actor is `scheduler` for the engine's own steps,
`policy` for a retry and `user:<name>` for a request from the command line.
The reason of a retry carries the error of the attempt that failed, as in
`retry in 200ms: ConnectionError: 429 Too Many Requests`, and the reason of a
failure carries the last error. States are described in
[Tasks and flows](tasks.md#task-states).

## The whole terminal

`vetflow top` keeps all of this on the screen and up to date, so that you can go
from the list of runs to a run, one of its tasks and what it logged.

```text
01MAQZ7T4N2C  shop  prices  waiting  4.6s

  TASK      STATE    PREV     ATTEMPT  STARTED              DURATION
  extract   done     running  1        2026-12-26 09:12:03  208ms
  clean     done     running  1        2026-12-26 09:12:03  12ms
  enrich    failed   running  3        2026-12-26 09:12:03  1.1s
> publish   waiting  running  1        2026-12-26 09:12:03  402ms

waiting for approval by the shop team
enter open  l log  t timeline  c cancel  C with what follows  R retry  a approve  x reject  p pause  r resume
/ filter  esc back
```

The arrows move, `enter` opens the selected row and `esc` goes back. The last
lines say which keys work on each screen, and `/` leaves only the rows with some
text, such as `failed`. The keys that steer a run write the same requests as the
commands below. Cancelling asks first, and rejecting asks for the reason, which
is the feedback of the task.

The list has the newest 500 runs. For older ones use `vetflow runs` with its
filters.

## On a web page

`vetflow ui` shows the same on a web page. It opens with what `vetflow status` says
about today, and has the list of runs, the graph
of each with its tasks and the time they ran, and the history, steps, verdicts,
output and log of a task. It prints the address to open.

```text
$ vetflow ui
http://127.0.0.1:8400/?key=5b0c1f8e2a9d47c36e10b7f4d8a2c915
only this machine can open it, and only with that key. ctrl-c stops it
```

![A run with a retried task and another that waits for approval](images/ui-run.png)

The graph has the tasks that the flow declares. The instances of a mapped task and
the tasks of a flow inside it are in the table.

The page only reads, and stays up to date while it is open. It shows what tasks
returned, which the store keeps encrypted, so it never listens on the network and
asks for the key, which is another one each time and keeps out other users of the
same machine. To see it from another computer, forward the port with
`ssh -L 8400:127.0.0.1:8400 <machine>` and open the same address there.

`--port` changes the port, and `--port 0` takes any that is free.

## Where the time went

`vetflow timeline` draws the tasks of a run as bars, to see what ran together
and what the rest waited for.

```text
$ vetflow timeline 01MAQXBF
01MAQXBFDNX1F9BHWB87R6CG6B  demo  weather  succeeded  duration 1.2s

stations  ██████████                                                    208ms
prices    ░░░░░░░░░░░░░░░          ███████████████                      608ms
fetch               █████████████████████████                           510ms
report                                            ███████████████████   402ms
          0s                                                      1.2s
```

A light bar is an attempt that failed or had its output rejected, so here
`prices` was tried twice, with the wait before the retry in between. The time on
the right adds up the attempts. The scale stops while the run is paused
or waiting. As in `vetflow show`, `--all` draws every instance
of a large mapped task.

## How a flow does over time

One run says little about whether a verifier or a prompt is any good. `vetflow
stats` puts the runs of a flow together, all of them or those of the last days.

```text
$ vetflow stats summaries --since 30d
news/summaries  212 runs, 205 succeeded, 7 failed
half of them took up to 41.2s, and 95% up to 1m58s
the calls to models used 918204 tokens and cost 3.1210

TASK       OK   FAILED  SKIPPED  CACHED  RETRIES  REJECTED  RECOVERED  P50    P95    CRITICAL  TOKENS  COST
fetch      212  -       -        64      9        -         -          1.1s   4.0s   4%        -       -
summarize  205  7       -        -       58       49        42         18.3s  52.7s  91%       918204  3.1210
publish    205  -       7        -       -        -         -          240ms  410ms  1%        -       -
```

`REJECTED` counts the tasks whose output a verifier turned down at least once,
and `RECOVERED` those of them that succeeded in the end, after a retry or a
repair. `P50` and `P95` are the times that half and 95% of the attempts stayed
under, without their verifiers. `CRITICAL` is the part of the time that the runs
spent waiting for that task, so making a task with a small one faster changes
little. It follows each run back from the last task to end, each time to the
last one that had ended before.

The instances of a mapped task count one by one. Runs that have not ended and
replays are left out. It needs no key, since it only reads metadata, and a column
that no task has anything for is not shown. `--json` has every figure.

## What a task wrote

A task writes to its log with `vf.log` in Python or `ctx.log` in Rust, one
line per call. `vetflow logs` shows those lines with their time, under the
attempt that wrote them, so the lines of a failed attempt stay apart from the
retry that followed.

```python
@vf.task(retries=2)
def fetch(city: str) -> dict:
    vf.log(f"asking for {city}")
    ...
```

```rust
Task::new("fetch", |ctx| async move {
    ctx.log("asking for Madrid");
    // Work on another thread writes through a copy of the logger.
    let logger = ctx.logger();
    ctx.blocking(move || logger.log("parsing the answer")).await?;
    Ok(json!({}))
})
```

```sh
vetflow logs 01M9WETP/fetch
```

```text
attempt 1
2026-12-15 09:59:10  asking for Madrid
attempt 2
2026-12-15 09:59:12  asking for Madrid
```

`--attempt 2` shows only that attempt, and an attempt the task never reached
is an error. `--follow` keeps printing new lines until the attempt, or the task,
ends. A running task's lines reach the store
within one poll interval of the engine, a quarter of a second by default.
Secrets of the task are replaced with `[redacted]` before a line is saved, and
`vetflow prune` deletes the logs together with their run.

Only these calls are kept. What a task prints, or sends to Python's `logging`
or to `tracing` in Rust, goes wherever the program sends it, as before. In
Python, `vf.log` finds the attempt through a context variable, so a thread
that a task starts on its own writes to stderr unless it runs in a copy of
the task's context. Outside a task, as when a test calls the function
directly, `vf.log` prints to stderr too.

## Following a run live

`vetflow watch` follows a run until it ends, the newest one when no run is
given. In a terminal it keeps one line per task and redraws them as the run
goes on, with a spinner on the tasks that are running and a mark on those
that finished.

```text
⠼ 01M9V4E4RPZB  weather  report  running  2.1s
  ✔ fetch    done     1.5s
  ⠸ average  running  0.6s  attempt 2
  · report   pending
```

The line of a task with instances says how many instances
succeeded, as in `14 of 30`, and instances come and go under it by the same
rule as in `show`.

When the output is not a terminal, for example in a pipe or a CI log, it
prints one line per change of state instead, and with `--json` one history
entry per line. It exits with an error when the run fails or is cancelled, so
a script can wait for a run with it. A run that waits for a person also ends
the watch, with an error, since it may wait for days.

## Steering a run

```sh
vetflow pause 01M9WETP
vetflow resume 01M9WETP
vetflow cancel 01M9WETP/load --downstream
vetflow retry 01M9WETP/clean
```

| Action | Effect |
| --- | --- |
| `pause` | No new task starts. Running tasks finish, their results are kept, and then the process lets the run go. |
| `pause --hard` | Running tasks are also stopped and return to `pending`. |
| `resume` | Scheduling continues from the current state. |
| `cancel <run>/<task>` | The running attempt is stopped, the task becomes `cancelled`, and the tasks that need it become `skipped`. |
| `cancel <run>/<task> --downstream` | The task and every task that depends on it become `cancelled`. |
| `cancel <run>` | Every unfinished task becomes `cancelled`. |
| `retry <run>/<task>` | A `failed` or `cancelled` task, and its `skipped` dependants, return to `pending` in the same run, with all their retries again. Attempts continue from the last number. A finished run reopens as `running`, and a daemon or `vf.resume` continues it. |
| `replay <run>` | A finished run is run again as a new one with the answers its steps recorded, as [its chapter](replay.md) explains. |
| `approve <run>/<task>` | A `waiting` task becomes `verified`, and the tasks after it can run. |
| `reject <run>/<task> --reason "..."` | A `waiting` task's output is turned down, and its reject policy decides what follows. Under repair the task runs again with the reason as feedback. |

A cancelled task stops at its next `await` in Rust. A Python function, or
blocking work in Rust, cannot be interrupted halfway, so the task becomes
`cancelled` at once while the function keeps running in the background until
it returns, and its result is thrown away. A long one can
[look at `ctx.cancelled`](tasks.md#stopping-a-long-function) and return early. Every action is recorded in the
history with the user who requested it.

`approve` and `reject` decide on a task that waits for a person, as
[Checking outputs](verification.md#people-in-the-loop) explains. A run that
has nothing left to do but wait is not held by any process, so the daemon
continues it once the decision arrives, or `vf.resume` does.

A paused run is not held by any process either once its running tasks have
finished. `resume` on the command line asks for it to go on, and the daemon
picks it up then, or `vf.resume` does. Decisions on waiting tasks still apply
while a run is paused, but nothing new starts until it is resumed. A run
whose process died is continued by a daemon or by `vf.resume`, as
[Crashes and resume](durability.md) explains. `resume` also makes the daemon try again with a
`stuck` run, one [that it could not continue](durability.md#when-a-run-cannot-go-on).

## Cleaning up old runs

The store keeps every run until it is told otherwise. `prune` deletes the
finished runs created before an age, with their history, their control
requests, their stored outputs and the cache entries that point at them. It also
deletes the [events](scheduler.md#runs-that-an-event-starts) sent before then.

```sh
vetflow prune --older-than 30d --dry-run
vetflow prune --older-than 30d
```

```text
deleted 412 runs, 980 stored outputs and 35 events
```

Running, paused and waiting runs are never deleted, however old they are. A
cache hit copies the output into the run that used it, so a cache entry that
is still in use lives in a recent run and survives the prune, and only the
entries nobody used since the cutoff go. `--dry-run`
prints the same counts without deleting anything. The whole deletion is one
transaction, so a prune that is interrupted deletes nothing.

## Destroying the content of a run

`shred` destroys the key of one finished run, so its params, outputs, logs,
reasons and feedback can never be read again, in this store or in any copy
made from now on. Its states, times, attempts and who acted stay, and its
history still verifies. A cache entry that pointed at its outputs becomes a
miss, so the task runs again the next time. There is no undo, so it takes the
full run id and not a prefix.

```sh
vetflow shred 01MA2Q5M2DJ4VQ1E8ZK0R5W3TN
```

```text
shredded run 01MA2Q5M2DJ4VQ1E8ZK0R5W3TN, its content cannot be read any more
```

SQLite overwrites the deleted key in the file at once, and
[a Postgres server](store.md#a-store-in-postgres) may take longer. A copy of the store
made before the shred, together with the master key, still opens the run, so
backups need the same care. `show` and `task` then say that the content was
shredded, and `logs` refuses.

## Without the key

The metadata of a store reads without its master key, such as on a machine
the store was copied to without the key. `runs`, `show`, `task` and `watch`
show states, attempts, times and verdicts, leave out the params, outputs and
reasons, and say why. `verify` checks the whole history and says that it left
the outputs out. `logs` needs the key. So does a rejection with its reason
and a retry, while pause, resume and cancel work without it.

## Checking that a history was not changed

Every transition of a run carries a hash of everything recorded before it,
so a history that was edited afterwards no longer adds up. `verify` walks
that chain again for one run, or for all of them with `--all`.

```sh
vetflow verify --all
```

```text
RUN                         HISTORY  PROBLEM
01MA2Q5M2DJ4VQ1E8ZK0R5W3TN  intact
01MA2Q4X8P6C3B0J1NWJ7Y5D2H  broken   transition 112 does not match the history before it
```

It exits with an error when any run is broken, so it fits a scheduled check.
The first transition that does not match is the one that was changed, or one
before it whose hash someone recomputed. It also says when a verdict belongs
to no transition, when an output is missing or no longer matches its hash, and
when the newest transitions of a run are missing. Without the run's key, as
after a shred, it checks everything but the outputs. What this does and does not
prove is in [Security](security.md#4-integrity-and-audit).

It also checks signatures. What a person asks for, such as an approval or a
cancellation, is signed with their key, and so is the end of each run with the key of
the user that ran it. A history that adds up and has a signature that does not count is
`unproven`, and the command fails too.

```text
RUN                         HISTORY   PROBLEM
01MA2Q5M2DJ4VQ1E8ZK0R5W3TN  unproven  the end of the run is signed with a key not known here, 9ab4...07
```

That is what you see on a copy of a store from another machine until you know the key of
its owner. `vetflow remote` prints it there, and `vetflow remote trust <name> <key>`
makes it known here without letting them in. The keys that count are in the file `signers`, next
to the default store. A key stays there after `vetflow remote deny`, and also your own
when you replace it, since what it signed before still counts. If a key was stolen, take
its line out of the file.

## In scripts

With `--json` every command prints JSON instead of a table, a list of runs for
`runs`, and an object with the run, its parameters and its tasks for `show`,
or with the history and the output for `task`. Times are in Unix
milliseconds. `watch` and `logs` print one JSON object per line instead, so
their output can be read while it is still coming. [The output of --json](json.md) has
every field of every command, and the exit codes.

```sh
vetflow runs --json --flow report --limit 1 | jq -r '.[0].state'
```

## Completions

`vetflow completions <shell>` prints a script that completes subcommands and
flags, for `bash`, `zsh`, `fish`, `powershell` and `elvish`. It needs no
store. Save it where the shell looks for completions.

```sh
# bash
vetflow completions bash > ~/.local/share/bash-completion/completions/vetflow
# zsh, with ~/.zfunc in fpath before compinit runs in ~/.zshrc
vetflow completions zsh > ~/.zfunc/_vetflow
# fish
vetflow completions fish > ~/.config/fish/completions/vetflow.fish
```

In PowerShell, add `vetflow completions powershell | Out-String | Invoke-Expression`
to the profile that `$PROFILE` names.

## All the commands

```sh
vetflow run <flow> [--param name=text] [--params JSON] [--alongside] [--wait]  # start a run now
vetflow backfill <flow> --from DAY --to DAY [--every 1d] [--parallel N] [--force]  # one run per interval
vetflow event <name> [--data JSON] [--key K] [--project P]  # start or go on with what waits for it
vetflow status [--since 7d]                 # how every flow is doing, what needs attention first
vetflow flows                               # flows that running processes serve
vetflow schedules [--restart <flow>]        # every schedule, with why those that ended did
vetflow workers [--retire NAME | --return NAME]  # machines that run tasks, and turning one off
vetflow runs [--project P] [--flow F] [--state S] [--since 2d] [--limit N]  # list runs, newest first
vetflow timeline <run> [--all]              # its tasks as bars over time
vetflow export <run>                        # send it as a trace to OpenTelemetry
vetflow stats <flow> [--since 30d] [--project P]  # how its tasks do over many runs
vetflow show <run>                          # tasks of a run with states and times
vetflow ui [--port N]                       # the same on a web page of this machine
vetflow top                                 # runs and tasks on the whole terminal
vetflow watch [<run>]                       # follow a run live until it ends
vetflow task <run>/<task>                   # one task: history, steps, verdicts, output
vetflow logs <run>/<task> [--attempt N] [--follow]  # what the task wrote to its log

vetflow pause <run> [--hard]
vetflow resume <run>
vetflow cancel <run>                        # the whole run
vetflow cancel <run>/<task> [--downstream]  # one task, or the task and its branch
vetflow retry <run>/<task>                  # re-run it and what depends on it
vetflow replay <run> [--from <task>] [--live]  # run it again with its recorded answers
vetflow approve <run>/<task>                # accept the output of a waiting task
vetflow reject <run>/<task> --reason "..."  # turn it down, the reason is the feedback
vetflow --host NAME pull <run>              # bring a finished run from another machine
vetflow pack <run> --for KEY > <file>       # the same in a file that only one person can read
vetflow unpack <file>                       # take a run from such a file
vetflow prune --older-than 30d [--dry-run]  # delete old finished runs
vetflow shred <run>                         # destroy the content of a finished run for good
vetflow verify <run> | --all                # check that histories were not changed
vetflow key [backup <file> | restore <file> | rotate]  # the master key of the store

vetflow register [--name N] -- <command>    # let the supervisor start this project
vetflow unregister <project>
vetflow serve <folder> [--max-runs N] [--metrics PORT]  # run a folder of TOML manifests on their schedules
vetflow ps                                  # registered projects, their process and next run
vetflow supervise                           # start every registered project and keep it running
vetflow service install | uninstall         # run the supervisor as a service of this user

vetflow completions <shell>                 # completion script for bash, zsh, fish, powershell or elvish
vetflow shim -- <program> [args]            # run a program as a process task, started by vetflow
```

The supervisor commands are explained in [The supervisor](supervisor.md), and
`serve` in [Flows of commands](manifests.md). What is still to come is in
[Operations](design/operations.md).
