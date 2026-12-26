# Projects and the store

Everything vetflow knows lives in one SQLite file, the store. It holds the
runs, the history and the logs of every task, the outputs, the cache, the
control requests from the command line and the registered projects. There is
no server in front of it. Every program and every `vetflow` command opens the file
directly.

## Which store

Without being told otherwise, every vetflow program of a user, in Python or
in Rust, uses the same file.

| System | Default store |
| --- | --- |
| Linux | `$XDG_DATA_HOME/vetflow/store-v8.db`, or `~/.local/share/vetflow/store-v8.db` |
| macOS | `~/Library/Application Support/vetflow/store-v8.db` |
| Windows | `%LOCALAPPDATA%\vetflow\store-v8.db` |

Sharing one file is what lets `vetflow runs` list the runs of every project
from any folder, and lets one supervisor look after all of them. Another file
is chosen in three ways, from the most to the least specific.

```python
vf.run(flow, store="runs.db", city="Madrid")    # one call
```

```rust
let engine = Engine::new("runs.db");             // one engine
```

```sh
export VETFLOW_STORE=~/projects/weather/runs.db  # every program and command
vetflow runs --store runs.db                     # one command
```

A separate file is useful for tests, which want a fresh store each time, and
for keeping a project apart from the rest. A program creates the store the
first time it needs it, while the `vetflow` command never creates one and
reports a missing file as an error, except for `vetflow register`, which has
to write the first record.

## Projects

Every flow belongs to a project. A project groups the runs of one code base,
so that `vetflow runs --project weather` shows only those, and keeps their
cache apart, so two projects never reuse each other's outputs even when both
have a flow called `etl`.

In Python the project is the `name` in the nearest `pyproject.toml` above the
file that creates the flow, or the name of that file's folder when there is
none. `vf.Flow("etl", tasks, project="weather")` sets it by hand. In Rust it
is the name of the running program, and
`Flow::new("etl").in_project(env!("CARGO_PKG_NAME"))` names it after the
crate instead, which stays the same when the binary is renamed.

The project is also how the [supervisor](supervisor.md) knows which process
serves which flows.

## Store formats

The number in the file name is the store format. A vetflow with a new format
never touches an older file. It starts a new one next to it, and
`vetflow runs` and `vetflow ps` mention the older files left in the folder,
whose runs only the older vetflow reads. Opening a store of another format
directly is an error that names both formats, and leaves the file as it was.

This means an upgrade that changes the format starts with an empty history
and an empty cache. While vetflow is before 1.0 that is the price of changing
the format freely, and the release notes say when it happens.

## Reading while a run writes

The store uses SQLite's WAL mode, in which readers do not wait for writers.
`vetflow show` and `vetflow watch` read a run while another process executes
it, and several processes can execute different runs of the same store at the
same time. Each write is short, so contention only shows with many runs
writing at once. A Postgres store for heavier use is tracked in
[#46](https://github.com/ptylabs/vetflow/issues/46).

The file must be on a local disk. SQLite's locks do not work reliably over
network file systems such as NFS or SMB.

Do not open the store with another SQLite library inside a program that is using
vetflow, such as the `sqlite3` module of Python. When two copies of SQLite share a
process each one drops the locks of the other, and that can
[damage the file](https://www.sqlite.org/howtocorrupt.html#multiple_copies_of_sqlite_linked_into_the_same_application),
also if one of them only reads. From another process it is fine, and the
[commands with `--json`](cli.md) give the same data without opening it.

## Size and backups

The store grows with every run, since history is never rewritten and outputs
are kept, one copy in every run that made or reused them. In the newsroom experiment, about 600 runs with small outputs over
one night left a store of 7 MB. `vetflow prune --older-than 30d` deletes the
finished runs older than that, as [the command line chapter](cli.md#cleaning-up-old-runs)
explains. SQLite reuses the space it frees, so the file stops growing but does
not shrink. `sqlite3 <store> VACUUM` shrinks it, while no run is writing.

Each run's history is a hash chain, and `vetflow verify --all` checks that
nothing in it was changed after it was written, as
[the command line chapter](cli.md#checking-that-a-history-was-not-changed)
shows.

A copy of the file taken while runs are writing may be inconsistent. The
`sqlite3` tool makes a safe copy at any time.

```sh
sqlite3 ~/.local/share/vetflow/store-v8.db ".backup 'vetflow-backup.db'"
```

The content of every run is encrypted with the run's own key, so the file
alone does not show it. That covers the parameters, the outputs, the log
lines, the feedback of verifiers, the reasons of the history (error messages,
retries, the reasons people give) and the reason of a pending rejection. The
ids of outputs are keyed hashes, which tell nothing about what they hold
either. The names of projects, flows, tasks and verifiers, labels, states, attempts,
who acted, times, tokens and costs stay readable, since they are what
inspecting and scheduling runs needs. On
Linux and macOS the default folder is
created readable only by its owner. Secrets never reach the store, as
[Secrets](secrets.md) explains.

## The master key

The first run in a store makes a master key, which is kept outside the
store, and every run gets its own data key, sealed with it and kept with the
run. The run's content is encrypted with that data key.

The master key goes in the operating system's keyring, the Keychain on macOS,
the Credential Manager on Windows and the Secret Service on Linux. Where there
is no keyring, as in Docker images, CI runners and most servers, or where the
keyring refuses it, the key goes in a file next to the store, named like it
with `.key` at the end and readable only by its owner, and vetflow logs a
warning that says so. A file next to the store always wins over the keyring,
so a store copied together with its key keeps working.

A locked keyring may ask for its password on that first run, which waits for
the answer. Other processes keep using the store meanwhile. Setting
`VETFLOW_KEYRING=off` keeps the master key out of the keyring. A Rust program
can also leave the keyring out of the build by turning off the default
`keyring` feature of the `vetflow` crate, which saves the crates the Linux
keyring needs.

`vetflow key` says where the key of a store is.

```sh
vetflow key backup ~/vetflow-master.key
vetflow key restore ~/vetflow-master.key
vetflow key rotate
```

Losing the master key means losing the content of every run, so
keep a backup somewhere other than the store, such as a password manager.
`backup` writes the key to a new file readable only by you and never prints
it. `restore` puts it back where the store looks for it, after checking that
it is the key of that store. `rotate` replaces the key with a new one and
seals every data key again without touching the data. Backups of the old key
stop working then, so make a new one. A rotation that is interrupted leaves
the store readable, and the next time vetflow opens it the rotation
finishes.

Without the master key the metadata of every run still reads, and
`vetflow shred` destroys the data key of one run so that its content is gone
for good, as [the command line chapter](cli.md#destroying-the-content-of-a-run)
explains. From Rust, `Store::content` says whether the content of a run can be
read here, and `Store::shred` does what the command does.
