# Tasks on another machine

> Experimental. The options and what the two machines say to each other may still
> change, so use the same version of vetflow on both.

A common setup is a small server that is always on and another machine with the GPU.
One of them runs the flows and keeps the store. The other one lends a hand with the
tasks that ask for it.

```python
import vetflow as vf

@vf.task
def dataset() -> list[str]:
    return ["first text", "second text"]

@vf.task(on="gpu", retries=2, timeout=3600)
def train(dataset: list[str]) -> dict:
    return {"loss": 0.1, "samples": len(dataset)}

@vf.task
def publish(train: dict) -> str:
    return f"published with loss {train['loss']}"

flow = vf.Flow("models", [dataset, train, publish], project="models")
```

`on="gpu"` says that `train` runs on a machine that takes tasks called `gpu`. The name
is yours to choose. The rest of the flow stays where it is.

## Setting it up

The two machines recognise each other by their keys. [From another
machine](remote.md) explains them, and `vetflow remote` prints the one of each user.

On the server, let the other machine in as a worker and tell `vf.serve` where to
wait for it.

```sh
vetflow remote allow desktop 5f1c...e2 --role worker --takes gpu
```

```python
vf.serve([flow], workers="0.0.0.0:8402")
```

`--takes gpu` keeps that machine to those tasks, whatever it asks for. Without it, it can
take the ones of any name.

On the machine with the GPU, remember the server and leave `vf.work` running, with the
same flow.

```sh
vetflow remote add minipc minipc.lan:8402 9ab4...07
```

```python
vf.work([flow], host="minipc", takes="gpu")
```

If you already added the server for `vetflow --host`, there is no need to add it
again. Give the other port with `port=8402`.

The worker is the one that connects, so it can be behind a router. It keeps trying
while the server is not there. `slots=2` lets it run two tasks at a time.

In Rust the same things are `Task::on`, `Daemon::workers` with `Workers::at`, and
`Worker`.

## What stays the same

Retries, timeouts, the cache, verifiers, budgets and [steps](steps.md) work as for any other
task, since the server decides all of that. The log of the task arrives while it runs.
Cancelling the run stops the function there too.

`vetflow show` has a column with the worker of each task, and `vetflow task` tells which
one had each attempt.

## Which machines there are

`vetflow workers` lists the ones that have connected, with the tasks they take and what
each one is running. One that is not there any more says `gone`, with the last time it was
seen.

```text
WORKER   STATE  SLOTS  TAKES  DAEMON        SEEN                 RUNNING
desktop  busy   1/1    gpu    0.0.0.0:8402  2026-12-26 09:14:02  01KDCN3T5W8QZ6H2M4V7XB9RAE/train
```

To turn a machine off without losing what it is doing, retire it first.

```sh
vetflow workers --retire desktop
```

It finishes the task it has and gets no more. Once the list says `retired` rather than
`retiring`, it can be turned off. `vetflow workers --return desktop` gives it tasks
again, and until then it stays retired, also after it restarts.

## Secrets

The secrets of the task are read on the worker, from its own environment, files or
keyring. The server does not need to have them, and they are taken out of what the
task returns or logs before that leaves the machine.

## When something goes wrong

- When no worker is free, the task waits as `pending`. That does not count against its
  timeout, and both `vetflow show` and its log say what it is waiting for.
- When a worker is turned off or stops answering for 30 seconds, the task
  starts again on the next one. The steps that had finished are not repeated. The first two
  workers that a task loses do not count as a failure. From the third on they do,
  since the task may be what brings them down.
- `vetflow remote deny` takes a worker out, and what it was running goes to another.
- The code of the tasks does not travel, so both machines need the same one. A worker
  whose function is different is left without that task, and `vetflow show` names it.

## Limits

- Only a flow that `vf.serve` or a Rust `Daemon` runs can use workers. With `vf.run`, a task
  that has `on` fails.
- What a task reads, and what it returns, has to fit in 64 MB. Give the place of a
  large file rather than its content.
- A task there cannot take turns of a pool with `ctx.turn` nor read other runs with
  `ctx.output_of`, since both need the store. The `pool` option of the task does work.
- A budget learns of each step once it has been made, so the one that goes over it is
  the last one and not the first that is stopped.
- It does not choose the best machine, start machines or copy code to them.
