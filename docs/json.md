# The output of --json

Every command that has something to say prints JSON with `--json`, for scripts and other
programs. This page has every field. A test reads it and compares it with what the
commands print, so it is never behind.

Fields may be added in any version, so ignore those that you do not know. None is
removed, renamed or given another type before version 2.0. The text of a `reason`, an
`error` or a `problem` is for people and may change.

Times are Unix milliseconds. Those that end in `_ms` are how long something took, also
in milliseconds. A field "or null" is always there, and one "or missing" is not. The
states are those of [runs and tasks](tasks.md#task-states).

## How a command ends

| Exit code | Meaning |
| --- | --- |
| 0 | It did what was asked |
| 1 | It could not, or the answer is bad news. `watch` and `run --wait` end like this when the run did not succeed, `backfill` when some run did not, and `verify` when a history does not match |
| 2 | The command is not written well, such as an unknown option |

Errors go to stderr as text, also with `--json`. With `--host` the code is the one of the
command on the other machine, and 1 when it cannot be reached.

## Looking at runs

### vetflow status

| Field | Type | Meaning |
| --- | --- | --- |
| `since` | number | The runs created from then on are counted |
| `flows` | list of [status of a flow](#status-of-a-flow) | Those that need attention first |
| `idle_flows` | number | How many flows are not listed, because they have not run since then, no process has them and nothing is expected of them |

### vetflow runs

A list with these.

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | text | The id of the run |
| `project` | text | Its project |
| `flow` | text | Its flow |
| `created_at` | number | When it was created |
| `state` | text or null | Its state, `null` until some process takes it |
| `tolerated_failures` | number | How many instances of mapped tasks failed in a run that succeeded |
| `pulled` | [pulled](#pulled) or null | Where it comes from, if it [ran on another machine](pull.md) |

### vetflow show

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | text | The id of the run |
| `project` | text | Its project |
| `flow` | text | Its flow |
| `params` | any or null | Its parameters, `null` when they cannot be read here |
| `content` | [content](#content) | Whether its content can be read here |
| `replay` | [replay](#replay) or null | What it replays, if it is a [replay](replay.md) |
| `run` | [state of a run](#state-of-a-run) | How it goes |
| `tasks` | list of [task](#task) | Its tasks, each one after those it depends on |
| `verdicts` | list of [verdict](#verdict) | What the verifiers said |
| `dependencies` | text to list of text | For each task, by name, those it runs after. Tasks that run after none are left out |
| `step_usage` | text to [usage](#usage) | For each task, by name, what its steps and its verifiers used. Those that recorded nothing are left out |
| `budgets` | list of [budget](#budget) | The budgets of its tasks and its own |
| `pool_waits` | list of [pool wait](#pool-wait) | The pools that its tasks wait for |
| `worker_waits` | list of [worker wait](#worker-wait) | The tasks that no connected worker can take |
| `asks` | list of [question](#question) | The tasks that ask from time to time whether something is ready |
| `pulled` | [pulled](#pulled) or null | Where it comes from, if it [ran on another machine](pull.md) |
| `copies` | list of [copy](#copy) | Who took it to another machine |

### vetflow task

| Field | Type | Meaning |
| --- | --- | --- |
| `run` | text | The id of the run |
| `task` | [task](#task) | How it went |
| `history` | list of [change](#change) | Every change of its state |
| `steps` | list of [step](#step) | The calls it recorded |
| `verdicts` | list of [verdict](#verdict) | What its verifiers said |
| `input` | any or null | What a spawned task was given |
| `output` | any or null | Its output, once it has one that can be read here |
| `content` | [content](#content) | Whether the content of the run can be read here |

### vetflow watch

One [change](#change) per line, until the run ends.

### vetflow logs

One of these per line.

| Field | Type | Meaning |
| --- | --- | --- |
| `seq` | number | Grows with every line |
| `attempt` | number | The attempt that wrote it |
| `line` | text | What it wrote |
| `at` | number | When |

### vetflow timeline

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | text | The id of the run |
| `run` | [state of a run](#state-of-a-run) | How it goes |
| `tasks` | list of [bars](#bars) | When each task ran |

### vetflow stats

| Field | Type | Meaning |
| --- | --- | --- |
| `runs` | number | The runs that ended, which the rest is about |
| `succeeded` | number | Those that succeeded |
| `failed` | number | Those that failed |
| `cancelled` | number | Those that were cancelled |
| `unfinished` | number | Those that have not ended |
| `duration` | [percentiles](#percentiles) or null | How long they took |
| `usage` | [usage](#usage) | What all their calls used |
| `tasks` | list of [task over time](#task-over-time) | Each task over all those runs |

### vetflow verify

A list with one of these per run, also with a single run.

| Field | Type | Meaning |
| --- | --- | --- |
| `run` | text | The id of the run |
| `intact` | boolean | Whether its history is as it was written |
| `proven` | boolean | Whether, besides, every signature in it counts |
| `outputs_checked` | boolean | Whether the outputs could be read, to compare them too |
| `break` | [break](#break) or null | The first change that does not match |
| `unproven` | [doubt](#doubt) or null | The first signature that does not count |
| `problem` | text or null | Either one, for people |

## Looking at the store

### vetflow flows

A list with these.

| Field | Type | Meaning |
| --- | --- | --- |
| `project` | text | The project of the flow |
| `flow` | text | Its name |
| `next_run` | number or null | When its next schedule starts a run |

### vetflow schedules

A list with these.

| Field | Type | Meaning |
| --- | --- | --- |
| `project` | text | The project of the flow |
| `flow` | text | The flow it starts |
| `schedule` | text | What it says, such as `cron 0 3 * * * UTC` |
| `next_run` | number or null | When it starts the next run |
| `started` | number | How many runs it started |
| `succeeded` | number | How many of them succeeded |
| `ended_at` | number or null | When the schedule ended |
| `ended_why` | text or null | Why |
| `skipped` | number | How many times it started no run because one was still going |
| `skipped_at` | number or null | When that last happened |
| `skipped_for` | text or null | The run that was going then |

### vetflow workers

A list with these.

| Field | Type | Meaning |
| --- | --- | --- |
| `name` | text | The name of the machine |
| `address` | text | Where its daemon waits for workers |
| `takes` | list of text | The names of the tasks it takes |
| `slots` | number | How many it can run at once, 0 when it is not connected |
| `running` | list of text | Those it runs now, as `<run>/<task>` |
| `seen_at` | number | When it was last connected |
| `retired` | boolean | Whether it gets no more tasks |

### vetflow ps

A list with these.

| Field | Type | Meaning |
| --- | --- | --- |
| `name` | text | The project |
| `folder` | text | Where its command runs |
| `command` | list of text | The command |
| `registered_at` | number | When it was registered |
| `state` | text | `running`, `restarting`, `starting` or `not supervised` |
| `pid` | number or null | Its process |
| `since` | number or null | Since when it is so |
| `detail` | text or null | Why it is restarting |
| `next_run` | number or null | When some schedule of its flows starts a run |

### vetflow key

| Field | Type | Meaning |
| --- | --- | --- |
| `location` | text or null | Where the master key is, `null` when it is not here |

### vetflow remote

| Field | Type | Meaning |
| --- | --- | --- |
| `key` | text | Your public key |
| `hosts` | text to [host](#host) | The machines that `--host` reaches, by name |
| `allowed` | text to [person](#person) | Those who may use the stores of this machine, by name |

## Asking for something

### vetflow run

With `--wait` it prints the lines of `watch` in place of this.

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | text | The id of the new run |
| `project` | text | Its project |
| `flow` | text | Its flow |

### vetflow replay

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | text | The id of the new run |
| `replay` | [replay](#replay) | What it replays |

### vetflow backfill

A list with one of these per interval, once they have all ended.

| Field | Type | Meaning |
| --- | --- | --- |
| `interval_start` | text | When the interval begins |
| `interval_end` | text | When it ends |
| `run` | text or null | The run that covers it |
| `state` | text or null | How that run ended |

### vetflow event

| Field | Type | Meaning |
| --- | --- | --- |
| `event` | number | The number of the event, which grows with each one |
| `name` | text | Its name |
| `project` | text | The project whose flows hear it |

### vetflow pause

`resume`, `cancel`, `retry`, `approve` and `reject` print the same.

| Field | Type | Meaning |
| --- | --- | --- |
| `run` | text | The id of the run |
| `task` | text or null | The task, when it is about one |
| `requested` | text | What was asked for, such as `pause` or `approve` |
| `reason` | text or null | The reason of a rejection |

### vetflow pull

Also what `vetflow unpack` prints.

| Field | Type | Meaning |
| --- | --- | --- |
| `run` | text | The id of the run, which is the same as on the other machine |

### vetflow shred

| Field | Type | Meaning |
| --- | --- | --- |
| `run` | text | The id of the run |
| `shredded_now` | boolean | `false` when its content was already gone |

### vetflow prune

| Field | Type | Meaning |
| --- | --- | --- |
| `runs` | number | How many runs were deleted |
| `outputs` | number | How many outputs |
| `events` | number | How many events that nothing waited for |
| `dry_run` | boolean | Whether it only counted them |

### vetflow export

| Field | Type | Meaning |
| --- | --- | --- |
| `run` | text | The id of the run |
| `spans` | number | How many spans were sent |

### vetflow workers --retire

| Field | Type | Meaning |
| --- | --- | --- |
| `worker` | text | The name of the machine |
| `retired_now` | boolean | `false` when it was retired already |
| `running` | list of text | What it still runs, as `<run>/<task>` |

### vetflow workers --return

| Field | Type | Meaning |
| --- | --- | --- |
| `worker` | text | The name of the machine |
| `returned_now` | boolean | `false` when it was not retired |

### vetflow register

| Field | Type | Meaning |
| --- | --- | --- |
| `name` | text | The project |
| `folder` | text | Where its command runs |
| `command` | list of text | The command |

### vetflow unregister

| Field | Type | Meaning |
| --- | --- | --- |
| `unregistered` | text | The project |

### vetflow key backup

`key restore` and `key rotate` print the same.

| Field | Type | Meaning |
| --- | --- | --- |
| `done` | text | `backup`, `restore` or `rotate` |
| `location` | text or null | Where the key is now |

## What they have in common

### Status of a flow

| Field | Type | Meaning |
| --- | --- | --- |
| `project` | text | The project of the flow |
| `flow` | text | Its name |
| `last_run` | [last run](#last-run) or null | The newest one, however old it is |
| `succeeded` | number | How many of the runs that are counted succeeded |
| `failed` | number | How many failed |
| `cancelled` | number | How many were cancelled |
| `unfinished` | number | How many have not ended |
| `next_run` | number or null | When a schedule starts the next one |
| `is_served` | boolean | Whether some running process has the flow |
| `attention` | list of [attention](#attention) | What someone should look at, empty when all is well |

### Last run

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | text | The id of the run |
| `state` | text or null | Its state |
| `created_at` | number | When it was created |
| `tolerated_failures` | number | As in `runs` |

### Attention

| Field | Type | Meaning |
| --- | --- | --- |
| `what` | text | `failed`, `stuck`, `abandoned`, `overdue`, `late`, `slow`, `waiting` or `paused`, as [How everything is doing](cli.md#how-everything-is-doing) explains |
| `run` | text or null | The run it is about, null when it is about the flow |
| `since` | number | Since when |
| `limit_ms` | number or null | The time that the flow allows, for `late` and `slow` |
| `reason` | text or null | Why it failed, is stuck or waits, which needs the key of the store |

### State of a run

| Field | Type | Meaning |
| --- | --- | --- |
| `state` | text or null | Its state |
| `previous` | text or null | The state before that one |
| `started_at` | number or null | When it started |
| `finished_at` | number or null | When it ended |
| `duration_ms` | number or null | From one to the other, or until now |
| `stuck_because` | text or null | Why nobody can go on with it, when it is `stuck` |
| `tolerated_failures` | number | As in `runs` |

### Pulled

| Field | Type | Meaning |
| --- | --- | --- |
| `from` | text | The key of the machine it comes from |
| `at` | number | When it arrived |

### Copy

| Field | Type | Meaning |
| --- | --- | --- |
| `actor` | text | Who took it |
| `key` | text | The only key that can read that copy |
| `at` | number | When |

### Task

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | text | Its name. An instance of a mapped or spawned task is `name[0]`, and one inside a flow is `flow/name` |
| `state` | text | Its state |
| `previous` | text or null | The state before that one |
| `worker` | text or null | The machine that ran its last attempt, if it was another one |
| `attempt` | number | The last attempt, 0 if it never ran |
| `started_at` | number or null | When it first ran |
| `finished_at` | number or null | When it ended |
| `duration_ms` | number or null | From one to the other, with its retries and their waits |
| `attempt_ms` | number or null | How long the last attempt took |
| `cached` | boolean | Whether its output came from the cache |
| `reason` | text or null | Why it is in that state, such as the error |
| `instance_of` | text or null | The mapped or spawned task that it is an instance of |
| `instances` | [instances](#instances) or null | How many it has, when it is that task |
| `withdrawn` | boolean | Whether the task that spawned it did not succeed, so it never runs |
| `labels` | list of text | The [labels](labels.md) of the data it handles |

### Instances

| Field | Type | Meaning |
| --- | --- | --- |
| `total` | number | How many there are |
| `succeeded` | number | How many succeeded |

### Change

| Field | Type | Meaning |
| --- | --- | --- |
| `seq` | number | Grows with every change of the store |
| `task` | text or null | The task, `null` when the run itself changed |
| `attempt` | number | The attempt |
| `state` | text | The state it went to |
| `reason` | text or null | Why |
| `actor` | text | Who caused it, such as `scheduler`, `retry-policy` or `cli:ann` |
| `output` | text or null | The hash of the output, when there is one |
| `labels` | list of text | The labels of the data |
| `at` | number | When |

### Step

| Field | Type | Meaning |
| --- | --- | --- |
| `seq` | number | Grows with every step |
| `attempt` | number | The attempt that made the call |
| `step` | text | Its name |
| `request` | any or null | What was asked |
| `answer` | any or null | What came back |
| `failed` | boolean | Whether the call failed |
| `error` | text or null | Why it failed |
| `started_at` | number | When it began |
| `took_ms` | number | How long it took |
| `usage` | [usage](#usage) or null | What it used, if that was recorded |

### Verdict

| Field | Type | Meaning |
| --- | --- | --- |
| `seq` | number | Grows with every verdict |
| `task` | text | The task |
| `attempt` | number | The attempt whose output it is about |
| `verifier` | text | The name of the verifier |
| `passed` | boolean | Whether it accepted the output |
| `feedback` | text or null | What was wrong with it, or what a verifier that passed it noted |
| `took_ms` | number | How long the verifier took |
| `at` | number | When |

### Usage

| Field | Type | Meaning |
| --- | --- | --- |
| `input_tokens` | number | Tokens sent |
| `output_tokens` | number | Tokens received |
| `cost` | number or null | What it cost, when a price is known |

### Budget

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | text or null | The task, `null` for the budget of the run |
| `limits` | [limits](#limits) | What it may use |
| `used` | [used](#used) | What it has used |

### Limits

| Field | Type | Meaning |
| --- | --- | --- |
| `tokens` | number or null | In and out together |
| `cost` | number or null | In the currency that the calls record |
| `time_ms` | number or null | While attempts run |
| `steps` | number or null | How many calls |

### Used

| Field | Type | Meaning |
| --- | --- | --- |
| `tokens` | number | In and out together |
| `cost` | number | What the calls with a price cost |
| `time_ms` | number | While attempts ran |
| `steps` | number | How many calls |
| `unpriced` | boolean | Whether some call used tokens and did not say what they cost |

### Pool wait

| Field | Type | Meaning |
| --- | --- | --- |
| `pool` | text | The name of the pool |
| `task` | text | The first of the tasks that wait for it |
| `since` | number | Since when |

### Worker wait

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | text | The task |
| `needs` | text | The worker it needs, for people |
| `since` | number | Since when |

### Question

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | text | The task |
| `since` | number | When it asked for the first time |
| `next_at` | number | When it asks next, or since when it asks now |
| `until` | number or null | Until when it waits, `null` for ever |

### Content

| Field | Type | Meaning |
| --- | --- | --- |
| `state` | text | `readable`, `no_key` or `shredded` |
| `why` | text or missing | With `no_key`, why the key cannot be used |

### Replay

| Field | Type | Meaning |
| --- | --- | --- |
| `run` | text | The run whose answers it takes |
| `from` | text or null | The task it starts from |
| `live` | boolean | Whether it makes the calls that have no answer |

### Bars

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | text | The task |
| `attempts` | list of [bar](#bar) | When it ran |

### Bar

| Field | Type | Meaning |
| --- | --- | --- |
| `started_at` | number | When the attempt began |
| `ended_at` | number or null | When it ended, `null` while it runs |
| `ended_as` | text or null | The state it went to, which is `pending` when it is tried again |

### Percentiles

| Field | Type | Meaning |
| --- | --- | --- |
| `p50` | number | Half of them took this long or less, in milliseconds |
| `p95` | number | All but one in twenty |

### Task over time

| Field | Type | Meaning |
| --- | --- | --- |
| `task` | text | The task, with its instances one by one |
| `succeeded` | number | How many succeeded |
| `failed` | number | How many failed |
| `skipped` | number | How many were skipped |
| `cancelled` | number | How many were cancelled |
| `cached` | number | How many took their output from the cache |
| `retries` | number | Attempts after the first |
| `checks` | number | How many times a verifier looked at an output |
| `rejections` | number | How many times it turned it down |
| `rejected` | number | How many tasks had an output turned down |
| `recovered` | number | How many of those succeeded in the end |
| `duration` | [percentiles](#percentiles) or null | How long its attempts took |
| `critical` | number | The part of the time of the runs, from 0 to 1, that they waited for it |
| `usage` | [usage](#usage) | What its calls used |

### Break

| Field | Type | Meaning |
| --- | --- | --- |
| `at` | text | `transition`, `output`, `verdict`, `step` or `head`, which is the end of the history |
| `seq` | number or missing | The `seq` of what does not match, except for `head` |

### Doubt

| Field | Type | Meaning |
| --- | --- | --- |
| `transition` | number or null | The `seq` of the change that a person made, `null` for the end of the run |
| `why` | text | `unsigned`, `forged` or `unknown_key` |
| `key` | text or missing | With `unknown_key`, the key |

### Host

| Field | Type | Meaning |
| --- | --- | --- |
| `address` | text | Where it listens, with its port |
| `key` | text | Its public key |

### Person

| Field | Type | Meaning |
| --- | --- | --- |
| `key` | text | Their public key |
| `roles` | list of text | What they may do |
| `takes` | list of text or missing | The names of the tasks that a worker may take, when not all |
