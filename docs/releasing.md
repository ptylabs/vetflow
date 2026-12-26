# Releasing

vetflow is published as one Python package on PyPI (`vetflow`) and three
crates on crates.io (`vetflow`, `vetflow-core` and `vetflow-cli`). All of them
take their version from the workspace version in the root `Cargo.toml`.

Releases go out from the `Release` workflow in GitHub Actions. It runs on
every update of `main` and looks for a tag named after the workspace version.
When the tag already exists it does nothing, and when it is missing it builds
the wheels and the source package, publishes them with trusted publishing, so
no registry token is ever stored in the repository, and then tags the version
and creates the GitHub release. Releasing a version is therefore the same as
merging the pull request that bumps it.

## Setting it up, once

Trusted publishing on crates.io only works for crates that already exist, so
the very first version of the crates is published by hand. PyPI can trust the
workflow before the project exists, so the Python package goes out from the
workflow from the start.

### 1. Accounts

1. Sign in to [crates.io](https://crates.io) with GitHub. In Account Settings,
   add and verify an email address, which crates.io requires before the first
   publish.
2. Create an account on [PyPI](https://pypi.org) and turn on two-factor
   authentication, which PyPI requires for publishing.

### 2. GitHub environments

In the repository, open Settings, then Environments, and create two
environments named `pypi` and `crates-io`. In each one:

1. Under Deployment branches and tags, allow only `main`.
2. Add yourself under Required reviewers. Every release then waits for your
   approval before anything reaches a registry.

### 3. Trust the workflow on PyPI

On PyPI, open Your account, then Publishing, and add a pending publisher for
GitHub with these values.

| Field | Value |
| --- | --- |
| PyPI project name | `vetflow` |
| Owner | `ptylabs` |
| Repository name | `vetflow` |
| Workflow name | `release.yml` |
| Environment name | `pypi` |

A pending publisher does not reserve the name. Until the first upload anyone
could still take it, so do not leave long between this step and step 6.

### 4. Publish the crates by hand, once

1. On crates.io, open Account Settings, then API Tokens, and create a token
   with the scopes `publish-new` and `publish-update`, limited to the crates
   `vetflow*`, with the shortest expiry offered.
2. From an up to date `main` with no local changes, check that everything
   packages.

   ```sh
   git switch main && git pull
   cargo publish --workspace --dry-run
   ```

3. Log in with the token and publish. Cargo publishes `vetflow-core` first and
   then the two crates that depend on it.

   ```sh
   cargo login
   cargo publish --workspace
   ```

4. Log out and revoke the token on crates.io, since it will not be needed
   again.

   ```sh
   cargo logout
   ```

### 5. Trust the workflow on crates.io

For each of the three crates, open its page on crates.io, then Settings, then
Trusted Publishing, and add a GitHub publisher with owner `ptylabs`,
repository `vetflow`, workflow `release.yml` and environment `crates-io`.

### 6. Publish the Python package

In the repository, open Actions, then Release, and run it on `main`. It
finds the crates already on crates.io and skips them. Approve both environments
when it asks. The workflow then tags the version and creates the GitHub release
with the wheels attached.

### 7. Check it from outside

In an empty directory, install what was published and run the example.

```sh
uv venv && uv pip install vetflow
curl -O https://raw.githubusercontent.com/ptylabs/vetflow/main/examples/etl.py
uv run python etl.py
cargo install vetflow-cli
vetflow runs
```

## Every release after that

1. In Actions, run the Platforms workflow on `main`. It builds the release
   wheels and runs the tests on macOS and Windows, which CI leaves out. When
   GitHub cancels a job because it found no free macOS machine, run the failed
   jobs again.
2. From a clean checkout, run the script with the kind of version you want,
   `patch`, `minor` or `major`. Add `--dry-run` first to see which version it
   would pick.

   ```sh
   python scripts/bump_version.py patch
   ```

   It starts a branch from `origin/main`, raises `version` in
   `[workspace.package]` and in the `vetflow-core` and `vetflow-cli` entries
   of `[workspace.dependencies]`, lets cargo update `Cargo.lock`, and opens
   the pull request with the GitHub CLI. It refuses when the current version
   has no tag yet, and when `schema.sql` changed since the last release
   without a new `STORE_FORMAT`. In that case raise it in its own pull
   request first. What is under `## Unreleased` in `CHANGELOG.md` becomes the
   part of this version, which is also what the GitHub release says.
3. Merge the pull request once CI passes. The Release workflow starts on its
   own, builds the packages and then waits for you to approve the `pypi` and
   `crates-io` environments. If GitHub cancels the macOS wheel for lack of a
   free machine, nothing asks for approval. Run the failed jobs again.
4. Check the new version from outside as in step 7.

The pull request is opened from your machine and not by a workflow on purpose.
GitHub does not run CI on pull requests created with the workflow token, and
`main` only accepts pull requests with green CI.

If you would rather not approve each release, remove the required reviewers
from both environments. Merging the bump then publishes it with no further
step.

## When something goes wrong

Neither registry accepts the same version twice, even after it is deleted.
The workflow takes that into account. PyPI skips files it already has, and
each crate is published only when crates.io does not list that version yet.
If a release fails halfway, for example PyPI got the new version and crates.io
did not, fix the cause and run the Release workflow again on `main`, or let
the next merge into `main` run it. It publishes only what is missing and then
tags the version.

If the published version itself is wrong, bump the patch version and release
again.

A broken version can be yanked, which hides it from new installs without
breaking projects that already pinned it. On crates.io that is
`cargo yank --version X.Y.Z <crate>`, and on PyPI it is in the release's
options in the project settings.
