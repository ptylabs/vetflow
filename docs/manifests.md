# Flows of commands

Some flows are only a few commands in a row, such as a nightly backup or a
report that a script builds. They do not need a Python or Rust program of
their own. A TOML manifest describes them, and `vetflow serve` runs every
manifest of a folder on its schedule, with the same store, retries, history,
logs and resume as any other flow.

```toml
# flows/backup.toml
project = "server"

[[schedule]]
cron = "0 3 * * *"
tz = "Europe/Madrid"

[[task]]
name = "dump"
cmd = ["pg_dump", "--file", "db.sql", "app"]
retries = 2
retry_delay = "1m"
timeout = "30m"

[[task]]
name = "upload"
cmd = ["./upload.sh", "db.sql"]
after = ["dump"]
env = { PATH = "/usr/local/bin:/usr/bin:/bin" }
```

```sh
vetflow serve flows/
```

It keeps running until Ctrl-C or SIGTERM. To have it started at boot and
restarted when it stops, register it with [the supervisor](supervisor.md),
from the folder of the project.

```sh
vetflow register --name server -- vetflow serve flows/
```

## The manifest

Each `*.toml` file in the folder is one flow. Its name is the file name
without `.toml` unless `name` says otherwise, and its project is the one of
the served folder, read from `pyproject.toml` or `Cargo.toml` there or else
the folder's name, unless `project` says otherwise. `max_parallel` limits the
tasks that run at once, four by default.

A `[[schedule]]` has a `cron` expression with five fields, or six when the
first is seconds, and `tz`, an IANA time zone that is `UTC` when left out. In place
of `cron` it can have one of these, explained in
[Schedules without a cron](scheduler.md#schedules-without-a-cron).

```toml
[[schedule]]
at = "2027-01-15T09:00"

[[schedule]]
every = "6h"
since = "end"                 # of the last run, or "start" when left out

[[schedule]]
after = { flow = "export", outcome = "succeeded", count = 1, delay = "30m" }

[[schedule]]
event = "invoice.created"     # sent with `vetflow event invoice.created`

[[schedule]]
files = "inbox/*.csv"         # relative to the manifest's folder
settle = "10s"                # how long they have to stay the same, 2s by default
```

Only `flow` is needed in `after`, which can also have a `project`.
`params` gives the parameters of the runs it starts, and `on_overlap` decides
what happens when the flow still has a run going, `skip`, `wait` or `allow`, as
described in [Schedules and the daemon](scheduler.md#a-run-that-is-still-going). With `interval = true` each run also
gets the two ends of [the time it covers](scheduler.md#intervals), and `until`,
`max_runs` and `until_succeeded` say [when it ends](scheduler.md#schedules-that-end). A flow without a schedule is still
continued when one of its runs is left unfinished.

A `[[task]]` has a `name` and a `cmd`, the program and its arguments as a
list, never through a shell unless the list starts with one. In place of `cmd` it can
have `wait_for`, see [Waiting for people and events](#waiting-for-people-and-events).
The rest is optional.

| Key | Meaning |
| --- | --- |
| `after` | Tasks that must finish first. |
| `approve` | Who has to approve the output before it counts. |
| `retries` | How many times to try again after a failure, 0 by default. |
| `retry_delay` | Wait before the first retry, such as `30s`, doubling after each one. |
| `timeout` | Longest time an attempt may take, such as `10m`. |
| `pool` | A limit shared with other runs, as `{ name = "db", slots = 2 }` or `{ name = "api", starts = 50, every = "1m" }`, see [Limits shared between runs](tasks.md#limits-shared-between-runs). |
| `cache` | Answer from the cache when the command and its inputs are the same. |
| `dir` | Folder to run in, relative to the manifest's folder, which is the default. |
| `env` | Variables for the command, whose environment is otherwise empty. |
| `output` | `log` by default, or `json` to make stdout the task's output. |
| `allow` | What the command may reach, on Linux only. Without it, whatever the user can. |

### Completion in the editor

A [JSON Schema](https://ptylabs.github.io/vetflow/manifest.schema.json) describes every
key. Editors with TOML support from Taplo, such as VS Code with Even Better TOML, use
it when the first line of a manifest names it, and then they complete the keys and
mark mistakes while you write.

```toml
#:schema https://ptylabs.github.io/vetflow/manifest.schema.json
```

It is a help while writing. `vetflow serve` checks more, such as a task that runs after
one that does not exist.

## How the commands run

Each command runs as a [`process` task](design/runners.md) through
`vetflow shim`. It starts in the manifest's folder with an empty environment
plus `env`. Without `PATH`, programs are looked for in `/bin` and
`/usr/bin` only, so a program elsewhere needs `PATH` in `env` or a full
path. Secrets do not belong in `env`. Manifests cannot declare secrets yet,
so a command that needs one reads it from a file of its own.

The command receives one JSON document on stdin with the run's parameters,
the outputs of the tasks it runs after, and its attempt. Many commands ignore
it. With the default `output = "log"`, what the command prints goes to the
attempt's log, which `vetflow logs <run>/<task>` shows, and the task has no
output. With `output = "json"`, stdout must be JSON and becomes the output,
which the tasks after it receive. Stderr always goes to the log, and an exit
status other than 0 fails the attempt, which is retried if `retries` allows.

With `allow` a command reaches only the files listed and the programs and
libraries of the system. `allow = {}` lets it reach nothing else.

```toml
[[task]]
name = "thumbnails"
cmd = ["./resize.sh"]
allow = { read = ["resize.sh", "photos"], write = ["thumbnails"], hosts = ["example.com:443"] }
```

All the keys may be left out, and `network = true` opens every host. Relative paths start at the
folder the command runs in, which is not readable itself unless listed. Where
the limits cannot be enforced the task fails without running the command.
[Runners](design/runners.md#limiting-what-a-program-can-reach) has the details
and what each system enforces. When vetflow was installed with `pip`, the
command can also read the folders of that Python installation.

The [example](https://github.com/ptylabs/vetflow/blob/main/examples/manifests/files.toml)
counts the files of its folder every minute in one task and passes the number
to the next.

## Waiting for people and events

With `approve` a task waits for a person once its command has ended well, and with
`wait_for` it runs no command and waits for an event, whose data is its output. The
run stops as `waiting` meanwhile, for days if it has to.

```toml
[[task]]
name = "quote"
cmd = ["./quote.sh"]
output = "json"
approve = "the sales desk"

[[task]]
name = "paid"
wait_for = { event = "payment", key = "order", within = "2d" }
after = ["quote"]
```

`key` names a parameter of the run or a task that this one runs after, and only an
event sent with that value counts. `within` fails the task when none arrives in that
time. Both can be left out, as [Waiting for an event](tasks.md#waiting-for-an-event)
explains. `vetflow approve`, `vetflow reject` and `vetflow event` answer from a
terminal.

## Telling someone

`on_success` and `on_failure` run a command when a run ends, and `on_waiting` when all
it has left waits for a person. They go at the top of the manifest, before the first
`[[schedule]]` or `[[task]]`.

```toml
on_failure = ["./tell.sh", "ops"]
on_waiting = ["./tell.sh", "sales"]
```

`on_late` runs one when the flow has not succeeded for the time in `succeeds_every`, or a
run takes longer than `takes_at_most`, and again when that is over.

```toml
succeeds_every = "26h"
takes_at_most = "90m"
on_late = ["./tell.sh", "ops"]
```

The command starts in the manifest's folder with an empty environment, like those of
the tasks but without their limits. It reads one JSON document on stdin, which says
what happened and has nothing that a task returned.

```json
{"project": "shop", "flow": "order", "run": "01MAR1AEHSXW6C9CXTN78J7KFD", "state": "waiting", "failed": [], "asked": {"quote": "the sales desk"}}
```

About something late it says which flow, and which run if it is one, and `late` is
`false` when it is over.

```json
{"project": "shop", "flow": "order", "run": null, "late": true, "message": "order has not succeeded for more than 1d 2h"}
```

A command that fails or takes more than a minute is logged and changes nothing in the
run. [Hearing about a run that ended, waits or is late](hooks.md) has the rest.

## Mistakes in a manifest

`vetflow serve` reads every manifest before it starts anything, and stops
with every mistake it finds, each with its file and line.

```text
flows/backup.toml:14: task `upload` runs after `dmup`, which is not a task of this flow
flows/backup.toml:9: `30 minutes` is not an age, write it like 30m, 6h, 2d or 1w
```

Unknown keys are mistakes too, so a typo never goes unnoticed. Process tasks,
and so manifests, need Linux or macOS for now.
