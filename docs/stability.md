# What a version promises

vetflow follows [semantic versioning](https://semver.org). From 1.0 on, a program,
a script or a store that works with one version works with every later version of the
same major number. Before 1.0 a patch version, such as 0.8.1, keeps that promise, and a
minor one, such as 0.9.0, may break it. The
[changelog](https://github.com/ptylabs/vetflow/blob/main/CHANGELOG.md) says what to
change when that happens.

## What the promise covers

| | What stays |
| --- | --- |
| Python | Every name of the `vetflow` module that does not start with an underscore, with its parameters |
| Rust | The public items of the `vetflow` and `vetflow-core` crates that are in their documentation |
| Command line | The commands, their options, [the output of `--json`](json.md) and the exit codes |
| [Manifests](manifests.md) | A folder of manifests that works |
| The store | A store that one version wrote opens in the later ones, with its history and its cache |
| [Programs](protocol.md) and [other machines](remote.md) | Two sides that speak a common version of the protocol understand each other |

New things can appear in any minor version, such as a field in the output of `--json`,
a variant in a Rust enum that is `non_exhaustive` or a command. A script should ignore
the fields it does not know.

Some things are left out, and may change in any version.

- The text that the command line prints for people, the web page of `vetflow ui`, and the
  words of error messages and logs. Scripts have `--json` and the exit codes.
- The tables of the store. Only vetflow should read them, and
  [`--json`](json.md) gives the same data. If you are curious,
  [`schema.sql`](https://github.com/ptylabs/vetflow/blob/main/crates/vetflow-core/src/schema.sql)
  explains each one.
- Whatever its page calls experimental, which today is
  [running tasks on another machine](workers.md).
- A result that was wrong because of a bug, or a door that a security problem left open.

## The store

Until 1.0, a new format starts an empty store next to the old one, as
[Store formats](store.md#store-formats) explains. The format of 1.0 is the first one that
is kept. If a later version needs another, it will come with a command that writes the
history in the new format to another file and leaves the old one as it was. An older
vetflow always refuses a newer store without touching it.

## When something goes away

What is going to be removed keeps working until the next major version, and warns first.
Python gives a `DeprecationWarning`, the Rust compiler says it, and the command line
writes it to stderr. The changelog says what to use instead.

## Systems and languages

| | Supported | When an old one is dropped |
| --- | --- | --- |
| Python | 3.11 and later, without the free-threaded builds | In a minor version, once Python no longer fixes it |
| Rust | 1.89 and later | In a minor version, and never for one released in the last six months |
| Linux | x86_64 and ARM, with glibc | In a minor version |
| macOS | Intel and Apple silicon | In a minor version, once Apple no longer fixes it |
| Windows | x86_64 | In a minor version, once Microsoft no longer fixes it |
| Postgres | 15 and later | In a minor version, once Postgres no longer fixes it |

[Limits on what a program can reach](design/runners.md#limiting-what-a-program-can-reach)
need Linux 6.2 or later. Everything else works the same on the three systems.

Every change is tested on Linux. macOS, Windows and Linux on ARM are tested before each
release, with the same tests and the package that is going to be published.

## Security fixes

The latest version gets the fixes. From 1.0 on, when a new major version appears, the
latest minor version of the one before gets them for another six months.
[SECURITY.md](https://github.com/ptylabs/vetflow/blob/main/SECURITY.md) says how to report
a problem.
