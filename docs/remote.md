# From another machine

The store is a file on one machine, often a small server that is always on. With
`--host` the usual commands work on it from anywhere that reaches that machine.

```sh
vetflow --host minipc runs --state failed
vetflow --host minipc logs 01M9WETP/load --follow
vetflow --host minipc retry 01M9WETP/load
```

The two machines recognise each other by their keys, as with SSH or WireGuard, and
everything between them is encrypted. There are no passwords.

## Setting it up

Every user has a key of their own. `vetflow remote` prints the public half of it,
which is not a secret. Run it on both machines.

```sh
vetflow remote
```

On the machine with the store, let the other one in under a name, and start to
listen. `--listen` with a port alone is only for programs on the same machine, so
give an address for others to reach it.

```sh
vetflow remote allow laptop 5f1c...e2 --role operator
vetflow remote serve --listen 0.0.0.0:8401
```

On your own machine, remember where the store is and which key has to be there.

```sh
vetflow remote add minipc minipc.lan:8401 9ab4...07
vetflow --host minipc runs
```

`vetflow remote serve` has to keep running. The [supervisor](supervisor.md) can take
care of it like of any project.

```sh
vetflow register --name remote -- vetflow remote serve --listen 0.0.0.0:8401
```

## What each one may do

`--role` can be given more than once.

| Role | What it adds |
| --- | --- |
| `viewer` | States, times, history and costs, without any content. This is what you get without `--role`. |
| `reader` | Parameters, outputs, logs and the reasons of failures, and [taking a run](pull.md) to their own machine. |
| `operator` | Starting, pausing, resuming, cancelling, retrying and replaying runs, backfills, events and retiring workers. |
| `approver` | Approving and rejecting what waits for a person. |
| `worker` | Running tasks with [`vf.work`](workers.md), and nothing else on this list. |

Operators and approvers read content too, since they need it to do their work, and can
take a run as a reader does. An
operator cannot approve, and an approver cannot start or cancel.

Some commands only work on the machine itself, whatever the role. Those are the ones
that destroy something or that manage the machine, such as `prune`, `shred`, `key`,
`register` and `remote`, and the interactive ones, `top` and `ui`.

The history shows the name you gave them for each thing they do, and not one that they
choose. An approval, a rejection, a cancellation and the like are also signed with your
key, on your machine and not on the server. The server also prints who asked for which command, without its arguments.

## Taking it back

```sh
vetflow remote deny laptop
```

It counts from the next command on, and one that is still running, such as `watch`,
ends within a few seconds. To change the roles of someone, allow them again.

A key that nobody allowed gets no answer at all, so the port tells a stranger nothing.
The server prints the key it refused, which helps when you are the one who knocks.

If a machine is lost, deny it on every server that knew it. To give a user a new key,
delete the file `identity` in the folder of vetflow, which is
`~/.local/share/vetflow` on Linux, and allow the new key where it is needed. What the
old one [signed](cli.md#checking-that-a-history-was-not-changed) still counts.

## Limits

`remote serve` lets others use the store with the permissions of the user who runs it,
so run it as the user who owns the store. Whoever can write to the files of that user can also
allow themselves. It only watches and steers the runs of that store. To run a task of a
flow somewhere else, see [Tasks on another machine](workers.md).
