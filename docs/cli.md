# CLI

One command, `vetflow`, installed with `pip install vetflow` or
`cargo install vetflow-cli`. It has two faces over the same store:

- **Commands** for scripts, CI and agents. Every command accepts `--json`.
- **A terminal UI** (`vetflow ui`) to watch and control runs live.

Both work while a run executes in another process, embedded or in the daemon:
they read the store directly (SQLite in WAL mode allows readers during
writes), and control actions are written to the store as requests that the
running process applies at its next scheduling step.

## Identifiers

| Item | Format | Example |
| --- | --- | --- |
| Run | ULID, sortable by time | `01JF3K8Q2ZB7` |
| Task | `<run>/<task name>` | `01JF3K8Q2ZB7/summarize` |
| Dynamic task | `<parent>.<name>#<n>` | `01JF3K8Q2ZB7/plan.step#3` |
| Attempt | number from 1 | `summarize` attempt 2 |

Prefixes are accepted when unambiguous, as in git.

## What is shown

For every task:

- name, id, runner and attempt number;
- current state, previous state and the full transition history, each with
  timestamp, reason and actor (`scheduler`, `policy`, `user`);
- queued time, start, end and duration, per attempt;
- cache hit or miss, with input and output hashes;
- verifier results with their feedback;
- tokens, cost and the journal entries (LLM and tool calls);
- logs, per attempt.

States are defined in [Scheduler](scheduler.md#task-states). Metadata is
readable by anyone with access to the store; inputs, outputs, logs and the
journal are encrypted and need the key (see [Security](security.md)).
Secrets are always shown redacted.

## Commands

Every command takes `--json`, and `--store <file>` to read another store.
Without it the command reads `VETFLOW_STORE` when set, and otherwise the store
every vetflow program on the machine uses by default, so it works from any
folder. A missing store is an error, never created.

| System | Default store |
| --- | --- |
| Linux | `$XDG_DATA_HOME/vetflow/store-v1.db`, or `~/.local/share/vetflow/store-v1.db` |
| macOS | `~/Library/Application Support/vetflow/store-v1.db` |
| Windows | `%LOCALAPPDATA%\vetflow\store-v1.db` |

The number in the file name is the store format. A vetflow with a new format
starts a new file, and `vetflow runs` and `vetflow ps` mention the files of
earlier formats left in the folder, whose runs only the older vetflow reads.

```sh
vetflow runs [--project P] [--flow F] [--state S]  # list runs
vetflow show <run>                          # tasks of a run with states and times
vetflow watch [<run>]                       # follow a run live until it ends
vetflow task <run>/<task>                   # one task: history, attempts, checks, cost
vetflow logs <run>/<task> [--attempt N] [--follow]
vetflow timeline <run>                      # Gantt of the run in the terminal

vetflow pause <run> [--hard]
vetflow resume <run>
vetflow cancel <run>                        # the whole run
vetflow cancel <run>/<task> [--downstream]  # one task, or the task and its branch
vetflow retry <run>/<task>                  # re-run it and what depends on it
vetflow approve <run>/<task>
vetflow reject <run>/<task> --reason "..."

vetflow replay <run> [--from <task>]        # re-execute with the recorded journal
vetflow stats <flow> [--since 30d]          # evaluation over many runs
vetflow audit verify <run>                  # check the hash-chained history

vetflow register [--name N] -- <command>    # let the supervisor start this project
vetflow unregister <project>
vetflow ps                                  # registered projects, their process and next run
vetflow supervise                           # start every registered project and keep it running
vetflow service install | uninstall         # run the supervisor as a service of this user

vetflow identity init                       # create the user key in the OS keyring
vetflow peer add <name> <public key>        # trust another daemon
vetflow peer list | remove <name>
```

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

When the output is not a terminal, for example in a pipe or a CI log, it
prints one line per change of state instead, and with `--json` one history
entry per line. It exits with an error when the run fails or is cancelled, so
a script can wait for a run with it.

## Projects on one machine

`vetflow register` records a project, its folder and the command that serves
its flows, such as a Rust binary with a `Daemon`, so that one supervisor per
machine can start it and keep it running. The name comes from `pyproject.toml`
or `Cargo.toml` in the folder, the same name its flows carry, and `--name`
sets another one. The program is looked up in `PATH` when registering, so the
supervisor does not depend on the environment it starts with. Registering is
the only command that creates the store when it does not exist yet.

```sh
vetflow service install          # once per machine
cd ~/src/weather
vetflow register -- ./target/release/weather-daemon
vetflow ps
```

```text
PROJECT  STATE    PID    SINCE                NEXT RUN             FOLDER
weather  running  41872  2026-12-14 18:02:11  2026-12-15 06:00:00  /home/me/src/weather
```

`vetflow supervise` starts the command of every registered project in its
folder, with `VETFLOW_STORE` pointing to its own store so their runs land
where `vetflow ps` looks. A process that exits is started again after a pause
that doubles from one second up to a minute, and `ps` shows it as
`restarting` with the reason. Registering, changing or unregistering a
project takes effect within a second. Only one supervisor works on a store,
and a second one waits until the first stops. Stopping the supervisor with
Ctrl-C, or through the service that runs it, stops the projects with it, and
their unfinished runs continue the next time they start. If the supervisor
alone is killed, its projects keep running and have to be stopped by hand.

`vetflow unregister <project>` stops its process and removes the record, and
leaves its runs in the store. The process gets SIGTERM first, so a
`vf.serve` or a Rust daemon can let its tasks finish and free its runs, and it
is killed only if it is still running 15 seconds later. Registering a project
again with another command or folder stops the old process the same way.

`vetflow service install` runs the supervisor as a service of the user, a
systemd user unit on Linux and a launchd agent on macOS, started at login and
restarted if it stops. The service gets the store and the `PATH` of the shell
that installed it, and installed from the Python package it starts
`python -m vetflow`. `--dry-run` prints the service file and the commands
instead of running them, which also helps to write a system-wide unit by hand.
If a different service file is already there, for example one installed from
another Python environment or for another store, the command stops without
touching it, and `vetflow service uninstall` has to remove it first.
On Linux a user service stops at logout unless lingering is enabled with
`loginctl enable-linger`, and the command says so when it is not. Its output
goes to `journalctl --user -u vetflow` on Linux and to
`~/Library/Logs/vetflow.log` on macOS. On Windows, start `vetflow supervise`
from Task Scheduler for now. `vetflow service uninstall` stops the service and
removes it, and registered projects stay.

## Control semantics

| Action | Effect |
| --- | --- |
| `pause` | No new task starts. Running tasks finish; their results are kept. |
| `pause --hard` | Running tasks are also stopped and return to `pending`. |
| `resume` | Scheduling continues from the current state. |
| `cancel <task>` | The running attempt is stopped; the task becomes `cancelled`, and tasks that need it become `skipped`. |
| `cancel --downstream` | The task and every task that depends on it become `cancelled`. |
| `cancel <run>` | Every unfinished task becomes `cancelled`. |
| `retry` | A `failed` or `cancelled` task, and its `skipped` dependants, return to `pending` in the same run, with all their retries again. Attempts continue from the last number. A finished run reopens as `running`, and the daemon (or `Engine::resume`) continues it. |

Stopping a task: `process` runners get SIGTERM and, after a grace period,
SIGKILL. `inline` tasks are cancelled cooperatively at their next `await` or
`ctx` call. Every action is recorded in the transition history with the user
who requested it, and signed once signing is enabled.

## Evaluation

`vetflow stats` aggregates runs of a flow, per task:

- success, failure and skip rates;
- verifier rejection rate and how often `repair` fixed it;
- duration percentiles (p50, p95), with queue time separated from run time;
- cache hit ratio;
- tokens and cost per run;
- the critical path: the chain of tasks that set the total duration.

## Terminal UI

```text
 vetflow  daily-report  01JF3K8Q2ZB7  running  00:04:12  $0.31        p pause  c cancel  q quit
 ──────────────────────────────────────────────────────────────────────────────────────────────
  TASK                 STATE      PREV       ATTEMPT  DURATION  CACHE  CHECKS  COST
  extract              verified   done       1        00:00:08  hit    1/1     -
  clean                verified   done       1        00:00:02  miss   2/2     -
  summarize            running    pending    2        00:03:51  miss   1/3     $0.31
  ├ summarize.doc#41   failed     running    3        00:00:12  miss   0/1     $0.02
  └ summarize.doc#42   running    pending    1        00:00:05  miss   -       $0.01
  publish              pending    -          -        -         -      -       -
 ──────────────────────────────────────────────────────────────────────────────────────────────
  summarize attempt 1  verifier judge rejected: "cites a figure not in the source"
```

Views: runs list, run detail (above), task detail (history, attempts,
checks, journal, logs) and timeline. Keys: `enter` open, `esc` back, `p`
pause, `r` resume, `c` cancel task, `C` cancel branch, `R` retry, `a`
approve, `x` reject, `t` timeline, `l` logs, `/` filter, `q` quit.
