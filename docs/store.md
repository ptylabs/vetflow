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
| Linux | `$XDG_DATA_HOME/vetflow/store-v3.db`, or `~/.local/share/vetflow/store-v3.db` |
| macOS | `~/Library/Application Support/vetflow/store-v3.db` |
| Windows | `%LOCALAPPDATA%\vetflow\store-v3.db` |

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

## Size and backups

The store grows with every run, since history is never rewritten and outputs
are kept. In the newsroom experiment, about 600 runs with small outputs over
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
sqlite3 ~/.local/share/vetflow/store-v3.db ".backup 'vetflow-backup.db'"
```

Anyone who can read the file can read every run and its outputs, since
encryption at rest is still to come. On Linux and macOS the default folder is
created readable only by its owner. Secrets never reach the store, as
[Secrets](secrets.md) explains.
