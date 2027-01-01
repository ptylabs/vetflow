# The format of the store

This page is for whoever wants to check a store without vetflow, move it somewhere else
or change the format. To read runs from a program, [`--json`](json.md) is the way, since
it gives the same data and [its fields are kept](stability.md).

[`schema.sql`](https://github.com/ptylabs/vetflow/blob/main/crates/vetflow-core/src/schema.sql)
is the definition. It says what each column holds, and it is the text that vetflow runs
to make a new store. A store in a file is a SQLite database with that number of format
in `user_version`. A store in Postgres has the same tables in a schema of its own, and
the number in a table called `store_format`. This page describes format 9.

## The tables

Those of the first group are the record of what happened. They only grow, and they stay
until the run is pruned.

| Table | A row is |
| --- | --- |
| `runs` | A run, with its params |
| `transitions` | A change of state of a task, or of the run when it names none. The last one is the current state |
| `verdicts` | What a verifier said about the output of an attempt |
| `steps` | A call that an attempt made with a step, and its answer |
| `blobs` | An output of a run |
| `logs` | A line that a task wrote |
| `controls` | What a person asked for, such as an approval or a pause |
| `budgets` | What a task or a run could use at most |
| `dependencies` | A task that another one comes after |
| `run_keys` | The key that opens the content of a run |
| `run_copies` | A copy of a run that someone took to another machine |

These belong to the whole store.

| Table | A row is |
| --- | --- |
| `store_keys` | The id of the store and the key that names its outputs. There is only one |
| `cache` | An output that later runs can take, and the run that has it |
| `events` | An event that was sent |
| `event_runs` | A run that an event started or that received it |
| `triggers` | A schedule and when it starts its next run |
| `seen_files` | A file that a schedule has already started a run for |
| `registered_projects` | A project that the supervisor starts |
| `retired_workers` | A worker that gets no more tasks |

The rest says what is going on now, and empties by itself.

| Table | A row is |
| --- | --- |
| `active_runs` | A run that has not ended, with the process that has it and until when |
| `pool_slots`, `pool_starts` and `pool_waits` | A task that has a place in a pool, started in one or waits for it |
| `event_waits` | A task that waits for an event |
| `expected_flows` | A flow that has to succeed every so often, and when it last did |
| `slow_runs` | A run that takes longer than its flow says, until somebody is told that it ended |
| `asks` | A task that asks from time to time whether something is ready |
| `worker_waits` | A task that waits for a worker |
| `workers` | A machine that has connected to a daemon to run its tasks |
| `served_flows` | A flow that a daemon has loaded |
| `supervisor` and `project_processes` | The supervisor and what it last saw of each project |

## What is encrypted

Every key has 32 bytes. The master key is outside the store. It seals the key in
`store_keys` and the one that each run has in `run_keys`, and the key of a run seals what
that run holds.

A sealed value is a random nonce of 24 bytes followed by what XChaCha20-Poly1305 gives
for it. The associated data is one of these texts, so that a value only opens in the
place it was made for.

| Value | Associated data |
| --- | --- |
| `store_keys.id_key` | `vetflow store` |
| `run_keys.key` | `vetflow run <id>`, with the id of the run |
| `runs.params` | `vetflow params` |
| `blobs.data` | `vetflow output <id>`, with the id of the output |
| `transitions.reason` | `vetflow reason` |
| `verdicts.feedback` | `vetflow feedback` |
| `logs.line` | `vetflow log` |
| `steps.request`, `answer` and `error` | `vetflow step request`, `vetflow step answer` and `vetflow step error` |
| `controls.reason` | `vetflow control reason` |
| `events.data` | `vetflow event` |

Events belong to no run, so their key is derived from the one in `store_keys` with BLAKE3
and the context `vetflow 2026-12-26 events`.

The id of an output is the BLAKE3 hash of its JSON, keyed with the one in `store_keys`. In
a run that was [pulled from another machine](pull.md), which is one with `runs.pulled_from`,
it is keyed with the one of that store, which stayed there. Its rows are as they were on
that machine, still sealed with the same key, and only the numbers that join them are others.

## The chain

Each hash is the BLAKE3, in hexadecimal, of a JSON array without spaces. Sealed values
take part in it by their own BLAKE3 hash, so the chain can be checked without any key.

The chain of a run starts with the hash of `"run"`, its id, its project, its flow, its
params, when it was created and what it replays, which is `null` in most runs. Each
transition then adds the hash of an array with

1. the hash before it
2. its run, task, attempt, state, reason and actor
3. the request it comes from, or `null`
4. its output, its labels as the text in the column, and its time
5. an array with its verdicts and another one with the steps stored since the one before

`runs.head` is the hash of the last transition.
[`chain.rs`](https://github.com/ptylabs/vetflow/blob/main/crates/vetflow-core/src/chain.rs)
has the exact order of the columns of verdicts, requests and steps.

`runs.signature` is the Ed25519 signature of the end of a run and
`controls.signature` the one of what a person asked for, each with the public key next to
it. [`sign.rs`](https://github.com/ptylabs/vetflow/blob/main/crates/vetflow-core/src/sign.rs)
says what they cover, and [Security](security.md#4-integrity-and-audit) what they prove.

## Changing it

A store of another format is refused and left as it was, so a change to a table needs a
new number, and there is one new number per version at most. A test compares the tables
with those of a store that an earlier build wrote, and fails when they differ and the
number is the same. [What a version promises](stability.md#the-store) says what happens
with the stores that people have.
