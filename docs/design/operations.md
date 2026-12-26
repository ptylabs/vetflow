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

[`vetflow top`](../cli.md#the-whole-terminal) shows the runs in a terminal. A
read-only web page with the same information is tracked in
[#65](https://github.com/ptylabs/vetflow/issues/65).
