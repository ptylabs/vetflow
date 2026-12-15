# Releasing

vetflow is published as one Python package on PyPI (`vetflow`) and three
crates on crates.io (`vetflow`, `vetflow-core` and `vetflow-cli`). All of them
take their version from the workspace version in the root `Cargo.toml`.

Releases go out from the `Release` workflow in GitHub Actions. It builds the
wheels and the source package, publishes them with trusted publishing, so no
registry token is ever stored in the repository, and then tags the version
and creates the GitHub release.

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

In the repository, open Actions, then Release, and run it on `main` with
"Publish the crates" turned off, since they are already on crates.io. Approve
the `pypi` environment when it asks. The workflow then tags the version and
creates the GitHub release with the wheels attached.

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

1. Open a pull request that bumps `version` in `[workspace.package]` and in
   the `vetflow-core` and `vetflow-cli` entries of
   `[workspace.dependencies]`, all in the root `Cargo.toml`, and runs
   `cargo check` so `Cargo.lock` follows. If `schema.sql` changed since the
   last release, raise `STORE_FORMAT` in the same pull request.
2. Once it is merged, run the Release workflow on `main` with "Publish the
   crates" turned on, and approve both environments.
3. Check the new version from outside as in step 7.

## When something goes wrong

Neither registry accepts the same version twice, even after it is deleted. If
a release fails halfway, for example PyPI got the new version and crates.io
did not, the simplest fix is to bump the patch version and release again.

A broken version can be yanked, which hides it from new installs without
breaking projects that already pinned it. On crates.io that is
`cargo yank --version X.Y.Z <crate>`, and on PyPI it is in the release's
options in the project settings.
