"""Checks that a new version number says what changed in the Rust API.

    python3 scripts/check_semver.py

It compares the crates with the last released version, and fails when a program
that builds with that one would not build with this one although the number
promises it. While the version in Cargo.toml is the released one there is
nothing to check, so only the pull request of a release does the work.
"""

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CRATES = ("vetflow", "vetflow-core")


def last_release() -> str:
    tags = subprocess.run(
        ["git", "tag", "--merged", "HEAD", "--sort=-v:refname"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    releases = [tag for tag in tags if re.fullmatch(r"v\d+\.\d+\.\d+", tag)]
    if not releases:
        sys.exit("check_semver.py: no release tags here, run `git fetch --tags`")
    return releases[0]


def main() -> None:
    manifest = (ROOT / "Cargo.toml").read_text()
    version = re.search(r'^version = "(.*)"$', manifest, re.MULTILINE).group(1)
    released = last_release()
    if released == f"v{version}":
        print(f"{version} is the last release, no new number to check")
        return
    packages = [part for crate in CRATES for part in ("--package", crate)]
    command = ["cargo", "semver-checks", *packages, "--baseline-rev", released]
    sys.exit(subprocess.run(command, cwd=ROOT).returncode)


if __name__ == "__main__":
    main()
