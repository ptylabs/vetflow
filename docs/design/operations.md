# Operations

> Not built yet. Each item links to its issue.

## Triggers

Schedules by the clock, after other flows,
[on events](../scheduler.md#runs-that-an-event-starts) and
[when files change](../scheduler.md#runs-that-a-file-starts) already work. One
that waits for an event halfway through a run is designed, in
[#179](https://github.com/ptylabs/vetflow/issues/179).

## Commands to come

```sh
vetflow identity init                       # create the user key in the OS keyring
vetflow peer add <name> <public key>        # trust another daemon
vetflow peer list | remove <name>
```

Task logs, filters in `vetflow runs`, `prune`, `approve`, `reject`,
`verify` and `replay` already work, see
[Watching and steering runs](../cli.md).

## Terminal UI and web page

```text
 vetflow  daily-report  01JF3K8Q2ZB7  running  00:04:12  $0.31        p pause  c cancel  q quit
 ──────────────────────────────────────────────────────────────────────────────────────────────
  TASK                 STATE      PREV       ATTEMPT  DURATION  CACHE  CHECKS  COST
  extract              verified   done       1        00:00:08  hit    1/1     -
  clean                verified   done       1        00:00:02  miss   2/2     -
  summarize            running    pending    2        00:03:51  miss   1/3     $0.31
  ├ summarize.doc#41   failed     running    3        00:00:12  miss   0/1     $0.02
  └ summarize.doc#42   running    pending    1        00:00:05  miss   -       $0.01
  publish              pending    -          -        -         -      -       -
 ──────────────────────────────────────────────────────────────────────────────────────────────
  summarize attempt 1  verifier judge rejected: "cites a figure not in the source"
```

It would have a list of runs, the detail of a run as above, the detail of a
task with its history, attempts, checks, journal and logs, and a timeline.
`enter` opens and `esc` goes back, `p` pauses, `r` resumes, `c` cancels a
task and `C` its branch, `R` retries, `a` approves and `x` rejects, `t` shows
the timeline, `l` the logs, `/` filters and `q` quits. A
read-only web page is tracked in
[#65](https://github.com/ptylabs/vetflow/issues/65).
