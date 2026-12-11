# Contributing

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
