# Security policy

vetflow handles secrets, private data and code written by agents, so
security reports get priority.

## Reporting a vulnerability

Do not open a public issue, pull request or discussion. Report it privately
through
[GitHub security advisories](https://github.com/ptylabs/vetflow/security/advisories/new)
with:

- the affected version or commit;
- what an attacker can do, and under which conditions;
- steps or code to reproduce it.

You will get an answer within 7 days. Once a fix is released, the advisory is
published with credit to you, unless you prefer to stay anonymous.

## Supported versions

The latest version gets the fixes, in a new patch version. Until 1.0 no older
version does. From 1.0 on, when a new major version appears, the latest minor
version of the one before gets them for another six months.
[What a version promises](docs/stability.md) has the rest.

## Scope

The threat model, and what vetflow does not protect against, is described in
[docs/security.md](docs/security.md).
