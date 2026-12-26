# Installation

vetflow is one engine with two ways in, a Python package and a Rust crate,
and one command line tool, `vetflow`, that works with both. You never install
a server or a database, because all the state lives in one SQLite file that
the engine creates on its own.

## Python

vetflow needs Python 3.11 or newer, on Linux, macOS or Windows. The package
ships compiled wheels, so no Rust toolchain is needed. The free-threaded builds of
Python, such as `python3.14t`, are not supported yet. The wheel follows the stable
interface of Python, so that one file works in every version, and those builds cannot
load it.

```sh
pip install vetflow
```

With uv, `uv add vetflow` adds it to a project. The package brings the
`vetflow` command with it. If the folder where pip puts scripts is not on your
`PATH`, `python -m vetflow` runs the same command.

```sh
vetflow --version
python -c "import vetflow; print(vetflow.__version__)"
```

The language model judges of `vf.judge` call providers through their own
SDKs, which come as extras. `vetflow[anthropic]` brings the Anthropic SDK and
`vetflow[openai]` the OpenAI one, which also reaches Ollama, vLLM, LM Studio
and any other server compatible with the OpenAI API.

```sh
pip install 'vetflow[anthropic]'
```

## Rust

The crate `vetflow` holds the engine, the store, the daemon and the
scheduler. Tasks are async, so a program also needs tokio, and values pass
between tasks as JSON through `serde_json`.

```sh
cargo add vetflow serde_json
cargo add tokio --features macros,rt-multi-thread,time
```

The `schema` feature adds `Task::schema`, which checks outputs against a JSON
Schema. It is off by default because the validator brings about forty crates
of its own.

```sh
cargo add vetflow --features schema
```

The `telemetry` feature sends each run as a [trace](traces.md) to the OpenTelemetry
collector that the environment names, and it is off because it brings an HTTP client.

The `postgres` feature lets the [store be in Postgres](store.md#a-store-in-postgres). The
command line tool always has it.

The command line tool comes in its own crate.

```sh
cargo install vetflow-cli
```

vetflow needs Rust 1.89 or newer. SQLite is compiled into the crate, so
nothing has to be installed on the system.

## Checking a download

The files of a release are built and signed by a GitHub workflow of this
repository, from 0.7.0 on. With the [GitHub command line](https://cli.github.com)
anyone can check that a wheel is one of them and that nobody has changed it since.

```sh
pip download vetflow --no-deps
gh attestation verify vetflow-*.whl --repo ptylabs/vetflow
```

Each wheel lists the crates that went into it, with their versions, in a CycloneDX
file of its `dist-info/sboms` folder. The same files are attached to the
[release](https://github.com/ptylabs/vetflow/releases), for tools that look for
known vulnerabilities.

## Where the state goes

The first run creates the store, a file called `store-v8.db` in the user's
data folder, `~/.local/share/vetflow` on Linux. Every vetflow program of the
user writes there unless told otherwise, which is why `vetflow runs` sees the
runs of every project without being told where to look.
[Projects and the store](store.md) explains how to use another file and how
projects share this one.

## Versions

Until 1.0, a new minor version of vetflow can change the API and the store
format. A new store format means a new file, such as `store-v8.db`, and
the old one stays untouched, so an upgrade never damages existing runs, but it
does not carry them over either. The
[changelog](https://github.com/ptylabs/vetflow/blob/main/CHANGELOG.md) says when this
happens, and [What a version promises](stability.md) what 1.0 changes.
