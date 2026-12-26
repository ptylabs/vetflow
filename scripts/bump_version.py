"""Opens the pull request that releases the next version.

    python scripts/bump_version.py patch|minor|major [--dry-run]

It starts a branch from an up-to-date origin/main, raises the workspace
version in Cargo.toml, lets cargo update Cargo.lock, gives the unreleased part
of CHANGELOG.md the version and the date, commits, pushes and opens the pull
request with the GitHub CLI. Merging that pull request releases the version,
since the Release workflow publishes every version of main that has no tag
yet. With --dry-run it only prints the version it would open.

It refuses when the current version has not been released yet, and when the
store schema changed since the last release without a new STORE_FORMAT, since
a new schema under the old format would break existing stores. It also refuses
when the changelog says nothing about what is unreleased.
"""

import datetime
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CARGO_TOML = ROOT / "Cargo.toml"
CHANGELOG = ROOT / "CHANGELOG.md"
SCHEMA = "crates/vetflow-core/src/schema.sql"
STORE_FORMAT = "crates/vetflow-core/src/schema.rs"

# The workspace version and the two workspace dependencies that carry it.
VERSION_LINE = re.compile(r'^version = "(\d+)\.(\d+)\.(\d+)"$', re.MULTILINE)
DEPENDENCY_LINE = re.compile(
    r'^(vetflow-(?:core|cli) = \{ path = "[^"]+", version = )"[^"]+"((?:, [^}]*)? \})$',
    re.MULTILINE,
)

# The heading of what is unreleased, when something other than a version follows it.
UNRELEASED = re.compile(r"^## Unreleased\n\n(?!## )", re.MULTILINE)


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=ROOT, check=True, capture_output=True, text=True
    ).stdout.strip()


def changed_since(tag: str, path: str) -> bool:
    diff = subprocess.run(
        ["git", "diff", "--quiet", tag, "origin/main", "--", path], cwd=ROOT
    )
    return diff.returncode != 0


def next_version(current: tuple[int, int, int], level: str) -> str:
    major, minor, patch = current
    if level == "major":
        return f"{major + 1}.0.0"
    if level == "minor":
        return f"{major}.{minor + 1}.0"
    return f"{major}.{minor}.{patch + 1}"


def main() -> None:
    args = sys.argv[1:]
    dry_run = "--dry-run" in args
    levels = [a for a in args if a != "--dry-run"]
    if len(levels) != 1 or levels[0] not in ("patch", "minor", "major"):
        sys.exit(__doc__)
    level = levels[0]

    if git("status", "--porcelain", "--untracked-files=no"):
        sys.exit("the working tree has changes, commit or stash them first")
    git("fetch", "--quiet", "--tags", "origin")

    main_toml = git("show", "origin/main:Cargo.toml")
    found = VERSION_LINE.search(main_toml)
    if not found:
        sys.exit("no workspace version in Cargo.toml")
    current = ".".join(found.groups())
    tag = f"v{current}"
    if not git("tag", "--list", tag):
        sys.exit(f"{current} is not released yet, there is no tag {tag}")
    if changed_since(tag, SCHEMA) and not changed_since(tag, STORE_FORMAT):
        sys.exit(
            f"{SCHEMA} changed since {tag}, raise STORE_FORMAT in {STORE_FORMAT} first"
        )

    if not UNRELEASED.search(git("show", "origin/main:CHANGELOG.md")):
        sys.exit("CHANGELOG.md has nothing under `## Unreleased`, say what changed")

    version = next_version(tuple(int(n) for n in found.groups()), level)
    if dry_run:
        print(f"would open the pull request for {current} -> {version}")
        return

    branch = f"chore/version-{version}"
    git("switch", "--quiet", "-c", branch, "origin/main")
    text = CARGO_TOML.read_text()
    text = VERSION_LINE.sub(f'version = "{version}"', text, count=1)
    text, bumped = DEPENDENCY_LINE.subn(rf'\g<1>"{version}"\g<2>', text)
    if bumped != 2:
        sys.exit(f"expected two workspace dependencies to bump, found {bumped}")
    CARGO_TOML.write_text(text)
    released = f"## {version}, {datetime.date.today()}\n\n"
    CHANGELOG.write_text(UNRELEASED.sub(released, CHANGELOG.read_text(), count=1))
    subprocess.run(["cargo", "update", "--workspace"], cwd=ROOT, check=True)

    git("commit", "--quiet", "-am", f"chore: version {version}")
    git("push", "--quiet", "-u", "origin", branch)
    body = (
        f"Version {version}. Merging it releases {version} to PyPI and crates.io,"
        " tags it and creates the GitHub release, through the Release workflow.\n\n"
        f"Changes since {tag}: "
        f"https://github.com/ptylabs/vetflow/compare/{tag}...{branch}\n"
    )
    subprocess.run(
        [
            "gh",
            "pr",
            "create",
            "--base",
            "main",
            "--head",
            branch,
            "--title",
            f"chore: version {version}",
            "--body",
            body,
        ],
        cwd=ROOT,
        check=True,
    )


if __name__ == "__main__":
    main()
