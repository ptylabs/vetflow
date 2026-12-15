# Design and roadmap

The chapters before this part describe what vetflow does today, and every
example in them runs on the current release. This part describes what is
designed and not built yet. It is here so that the direction is public and can
be discussed, and so that the rest of the book never has to say "planned" in
the middle of an explanation.

Each design is a proposal. The API in these pages can change before it is
built, and each one links to the issue where the work is tracked. When a
feature lands, its description moves out of this part and into the chapter
where it belongs.

- [Architecture](../architecture.md) explains the layers and the decisions
  behind them, and the order in which the milestones are built.
- [Security](../security.md) is the threat model and the layers of protection.
  Secrets and redaction work today, the rest is designed.
- [Verification](verification.md) covers checks on task outputs and what
  happens when they fail.
- [Richer dependencies](dependencies.md) covers conditional dependencies and
  tasks created while a run executes.
- [Agents and budgets](agents.md) covers limits on cost and time, the journal
  of external calls and replay.
- [Runners](runners.md) covers tasks written in other languages and sandboxed
  execution.
- [Operations](operations.md) covers the triggers, commands and views that are
  still to come.
