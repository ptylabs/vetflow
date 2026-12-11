# Contributing

Thanks for helping. Bugs, ideas, docs and code are all welcome.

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
- Pull requests are merged with a merge commit, never squashed, so every
  commit stays in the history.

## Commits

- Commit every small step, even if a later commit rewrites it. Connecting one
  module to another is already a step worth its own commit.
- Format: `type(scope): description`, in English.
  - `type`: `feat`, `fix`, `refactor`, `docs`, `test`, `perf`, `chore`, `ci`.
  - `scope`: `core`, `cli`, `py`, `docs`, `ci`, or omitted when general.
  - `description`: short and specific, imperative mood.

## Writing

Commits, pull requests, issues, comments and docs are read by people, so write
them the way you would explain the change to a colleague. Use plain, connected
sentences that say what changes and why. Avoid middle dots, semicolons, colons
that only introduce an explanation, and planning jargon such as "slice". This
applies to text written with the help of an AI agent too.

The same goes for code. Write it so that someone reading it in a year can
follow it, in the plain and idiomatic way the language is usually written.
Prefer a slightly longer version that is easy to read over a compact or clever
one, and add abstractions, generics or options only when something needs them
today.

## Versions

Versions follow `X.Y.Z` (semantic versioning). The workspace version in the
root `Cargo.toml` is the next release being prepared.

| Channel | Tag | Created |
| --- | --- | --- |
| canary | `vX.Y.Z-canary.N` | Automatically, on every update of `main` |
| alpha | `vX.Y.Z-alpha.N` | Manually, from the `Tag` workflow |
| beta | `vX.Y.Z-beta.N` | Manually, from the `Tag` workflow |
| release | `vX.Y.Z` | Manually, from the `Tag` workflow |

After a release, a pull request bumps the workspace version.

## Checks

The same checks as CI, before opening a pull request:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
