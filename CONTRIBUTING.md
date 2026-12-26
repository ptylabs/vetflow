# Contributing

Thanks for helping. Bugs, ideas, docs and code are all welcome.
Everyone who takes part follows the [code of conduct](CODE_OF_CONDUCT.md).

## Before you start

- **Questions and ideas** go to
  [Discussions](https://github.com/ptylabs/vetflow/discussions).
- **Bugs, feature requests and docs problems** go to
  [Issues](https://github.com/ptylabs/vetflow/issues/new/choose), using the
  templates.
- **Security vulnerabilities** are never reported in public; see
  [SECURITY.md](SECURITY.md).
- For anything bigger than a small fix, open an issue first so the approach
  can be agreed before you write the code.

## Using AI tools

You may use AI tools to help you write code, tests or docs, but you are the
author of everything you submit and you answer for all of it. Vibe coding is
strictly forbidden, and so is handing an issue to an agent and sending back
whatever it produces without thinking it through. We would rather receive
work done mostly by hand.

Code that an AI helped write is welcome only when you have read every line,
tested it, and understand it well enough to explain and defend it in review
without asking the tool again. If you cannot do that, the pull request is not
ready.

Stay within what the issue asks. A pull request that comes back with fixes
for problems nobody reported, extra features or rewrites of code the issue
did not touch will be closed, however good it looks. If you find a real
problem along the way, open a separate issue for it and show how to reproduce
it.

Mention in the pull request when an AI tool wrote a significant part of the
change, so the reviewer knows where to look more carefully. Reports and
comments follow the same rule. Do not post findings an agent claims to have
made unless you have checked them yourself.

## Workflow

1. Fork `ptylabs/vetflow` and clone your fork.
2. Create a branch from an up-to-date `main` (see naming below).
3. Commit in small steps and run the [checks](#checks).
4. Push to your fork and open a pull request against `ptylabs/vetflow:main`,
   filling in the template and linking the issue (`Closes #123`).
5. Keep "Allow edits by maintainers" enabled. CI runs once a maintainer
   approves it for your first contributions.

Maintainers follow the same rules from branches in the main repository.

By contributing you agree that your work is released under the
[MIT License](LICENSE).

## Branches and pull requests

- `main` is protected. Every change reaches it through a pull request with
  green CI; nobody pushes to it directly.
- One branch per change, named `<type>/<short-topic>`, for example
  `feat/daemon-cron` or `fix/resume-retries`.
- Keep pull requests small and focused on one feature or fix. If a change
  covers several things, split it into several pull requests.
- When the change matters to people who use vetflow, add a line to the
  `Unreleased` part of [CHANGELOG.md](CHANGELOG.md), written for them.
- Pull requests are merged with a merge commit, never squashed, so every
  commit stays in the history.

## Commits

- Commit every small step, even if a later commit rewrites it. Connecting one
  module to another is already a step worth its own commit.
- Format: `type(scope): description`, in English.
  - `type`: `feat`, `fix`, `refactor`, `docs`, `test`, `perf`, `chore`, `ci`.
  - `scope`: `core`, `cli`, `py`, `docs`, `ci`, or omitted when general.
  - `description`: short and specific, imperative mood.

## Versions

Versions follow `X.Y.Z` (semantic versioning). The workspace version in the
root `Cargo.toml` is the last version released, or the one being released
right after a bump, and the Python package takes the same version from it.

| Channel | Tag | Created |
| --- | --- | --- |
| alpha | `vX.Y.Z-alpha.N` | Manually, from the `Tag` workflow |
| beta | `vX.Y.Z-beta.N` | Manually, from the `Tag` workflow |
| release | `vX.Y.Z` | Automatically, by the `Release` workflow, when a new version reaches `main` |

A release starts with a pull request that bumps the workspace version, opened
by `scripts/bump_version.py`. Merging it publishes the version to PyPI and
crates.io. Until the next bump, alpha and beta tags carry the next patch
version, so they never sort before a version that is already out. Older
`canary` tags come from a time when every update of `main` was tagged, and no
new ones are made. The steps of a release are in
[docs/releasing.md](docs/releasing.md).

## Changing the store

The whole store is described in `crates/vetflow-core/src/schema.sql`, and
there are no migrations. A store file holds one format and is never rewritten
by an upgrade. To add a table or a column, edit `schema.sql` and raise
`STORE_FORMAT` in `crates/vetflow-core/src/schema.rs` in the same commit. The
default store's file name carries the format, so a vetflow with the new format
starts its own file and older ones keep theirs. Raise it once per release at
most, even if `schema.sql` changes several times before it.

`tests/kept.rs` of that crate has a store of each format since the first that is
kept. It fails when the tables change without a new number, when a new format has no
store there, and when an old store no longer opens. The top of the file says how to
write the new one.

## Checks

Every check lives in `scripts/check.py`, and CI runs that same script, so a
change that passes it locally passes CI too. Run all of it, with several groups at the
same time, or only some of them:

```sh
python3 scripts/check.py
python3 scripts/check.py rust deny
```

It needs the Rust toolchain, [uv](https://docs.astral.sh/uv/), Node.js for
`npx`, Java 11 or newer for the TLA+ models, and the tools from
`cargo install cargo-deny cargo-llvm-cov cargo-semver-checks mdbook`. Turn on
the pre-push hook once per clone, so a push that would fail CI stops on your
machine:

```sh
git config core.hooksPath .githooks
```

The `spec` group checks the TLA+ models in `spec/` with TLC. They describe
how processes share a run through the store, with its lease, crashes,
retries and the decisions people send on waiting tasks, and TLC tries every
order those steps can happen in. `Worker.tla` does the same for what a daemon and
the workers on other machines say to each other, when connections are cut and
workers disappear and come back. A change to that protocol, such as a new
write from the engine or a new way to take a run, should change the model in
the same pull request. Every configuration of a model must pass, except its
`Broken` one, which turns one safeguard off and must fail, so the model keeps
proving it can catch the bug that safeguard prevents. A part that would make
the main configuration too slow gets its own, as `RunPeople.cfg` does for
people.

`crates/vetflow-core/tests/properties.rs` checks the same invariants on the
real engine. It runs random flows, some of which wait for a person who turns
down the first outputs, drops them at random moments and resumes them, then
reads the history back. A failing case prints the flow it found,
and proptest writes its seed to a `.proptest-regressions` file next to the
test. Commit that file with the fix so the case keeps running. Set
`PROPTEST_CASES` to try more flows than the default.

The `postgres` group runs the tests of the engine and the command line with their
stores in a Postgres server, which it starts with Docker and throws away. Without Docker
it is skipped, and it uses the server that `VETFLOW_TEST_POSTGRES` names when it is set. A
test that looks inside the file of a store asks for one with `TempStore::in_file`.

The `semver` group compares the Rust API with the last release once the version
number has changed, and fails when the number promises less than what changed.
Before 1.0 a patch version must keep every program building, and a minor one may
break it. `vetflow-core` keeps the same promise as `vetflow`, since that crate
hands out its types. What is left out of the documentation with `#[doc(hidden)]`
exists for the Python package and the command line, and may change at any time.
So may the library inside `vetflow-cli`.

Pull requests merge only when the `gate` check is green and the branch is up
to date with `main`. The `gate` job passes only when every other CI job
passed, so no check can be skipped or left optional.

The Rust and Python tests also measure line coverage and fail below the
minimums at the top of `scripts/check.py`. When a change raises the coverage,
raise the minimum with it. It is never lowered.
