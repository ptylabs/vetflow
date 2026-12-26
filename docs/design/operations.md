# Operations

> Not built yet. Each item links to its issue.

## Triggers

Schedules by the clock, after other flows,
[on events](../scheduler.md#runs-that-an-event-starts) and
[when files change](../scheduler.md#runs-that-a-file-starts) already work, and so
do tasks that [wait for an event](../tasks.md#waiting-for-an-event).

## Commands to come

```sh
vetflow identity init                       # create the user key in the OS keyring
vetflow peer add <name> <public key>        # trust another daemon
vetflow peer list | remove <name>
```

Task logs, filters in `vetflow runs`, `prune`, `approve`, `reject`,
`verify` and `replay` already work, see
[Watching and steering runs](../cli.md).

## Web page

[`vetflow ui`](../cli.md#on-a-web-page) only reads. To pause, cancel, retry or
approve from it, it needs to know who is asking first.
