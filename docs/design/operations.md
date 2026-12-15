# Operations

> Not built yet. Each item links to its issue.

## Triggers

Cron schedules work today. These triggers are designed.

```python
flow.on_change("data/*.csv")          # file or directory changed
flow.on_event("invoice.created")      # event pushed through the API or CLI
```

Relative schedules, such as "an hour after the last run", are tracked in
[#25](https://github.com/ptylabs/vetflow/issues/25), schedules that end in
[#68](https://github.com/ptylabs/vetflow/issues/68), and starting a flow after
another one in [#67](https://github.com/ptylabs/vetflow/issues/67).

`vetflow backfill` will create one run per missing parameter value in a range,
respecting `max_parallel`
([#60](https://github.com/ptylabs/vetflow/issues/60)).

## A daemon without code

`vetflow serve flows/` will load flows made of external commands from a TOML
manifest, so a project does not need a Python or Rust program of its own to
be scheduled ([#11](https://github.com/ptylabs/vetflow/issues/11)).

## Commands to come

```sh
vetflow logs <run>/<task> [--attempt N] [--follow]
vetflow timeline <run>                      # Gantt of the run in the terminal
vetflow approve <run>/<task>
vetflow reject <run>/<task> --reason "..."
vetflow replay <run> [--from <task>]        # re-execute with the recorded journal
vetflow stats <flow> [--since 30d]          # evaluation over many runs
vetflow audit verify <run>                  # check the hash-chained history
vetflow prune                               # delete old runs
vetflow identity init                       # create the user key in the OS keyring
vetflow peer add <name> <public key>        # trust another daemon
vetflow peer list | remove <name>
```

Task logs are tracked in [#15](https://github.com/ptylabs/vetflow/issues/15),
filters by state and age in `vetflow runs` in
[#52](https://github.com/ptylabs/vetflow/issues/52) and `prune` in
[#56](https://github.com/ptylabs/vetflow/issues/56).

## Evaluation

`vetflow stats` will aggregate the runs of a flow, per task.

- success, failure and skip rates
- verifier rejection rate and how often `repair` fixed it
- duration percentiles (p50, p95), with queue time separated from run time
- cache hit ratio
- tokens and cost per run
- the critical path, the chain of tasks that set the total duration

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
[#65](https://github.com/ptylabs/vetflow/issues/65), and Prometheus metrics in
[#64](https://github.com/ptylabs/vetflow/issues/64).

## Run hooks

A command or a webhook called when a run ends, so that a failure can page
someone and a downstream system can pick up the result without polling the
store ([#59](https://github.com/ptylabs/vetflow/issues/59)).
