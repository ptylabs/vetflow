# The protocol of programs

Most programs that do the work of a task never see this. They run behind
`vetflow shim`, read one JSON document and print another, as
[Tasks in other languages](programs.md) shows. A program that speaks the protocol
itself needs no shim, and it can write to the log while it works and make
[steps](steps.md), so a retry does not repeat its calls.

This page is all you need to write a client in any language. The
[example in Python](https://github.com/ptylabs/vetflow/tree/main/examples/protocol) was
written from it, imports nothing of vetflow and runs in every check of the project.
In Rust, `vetflow::channel::connect_inherited` is a client that is already made.

```python
@vf.task(runner=vf.process("/srv/app/agent", channel=True), retries=3)
def summary(text: str) -> str: ...
```

With `channel=True` vetflow starts the program without the shim. In Rust,
`Task::process` always does.

## The socket

The program starts with a Unix socket open as file descriptor 3, connected to vetflow. On
Windows, which has no such descriptors, its standard input is a named pipe that does the
same, open to read and to write. It was opened for overlapped operations, so the program
has to use it that way.
Everything in both directions goes in frames. A frame is its length, as two bytes with
the high one first, and then that many bytes, up to 65,535.

## The handshake

The first frame comes from vetflow and is plain JSON.

```json
{"protocol": "vetflow-runner", "public_key": "<64 hex digits>", "token": "<64 hex digits>"}
```

The rest follows the [Noise Protocol Framework](https://noiseprotocol.org/noise.html)
with the pattern `Noise_IK_25519_ChaChaPoly_BLAKE2s` and an empty prologue. Use a
library for it, since most languages have one. The program is the initiator. Its static
key is a new one, made for this attempt, and the static key of the other side is
`public_key`.

The program sends the first message of the pattern in a frame, with this JSON as its
payload.

```json
{"token": "<the token it was given>", "versions": [2], "runner": "my client"}
```

`versions` are the ones that the program speaks, and `runner` is a name of your choice.
vetflow answers with the second message of the pattern, whose payload says which version
it chose.

```json
{"version": 2}
```

When vetflow does not accept the token or speaks none of the versions, it closes the
socket and says nothing. All of this has to end within five seconds, or the attempt
fails with a reason that starts with `handshake`. A failed handshake is not retried.

## Messages

After the handshake both sides send messages. A message is a JSON object in UTF-8 with a
`type`, up to 64 MiB long. It is cut in pieces of up to 65,518 bytes. Each one, with a
byte in front that is `1` in the last piece and `0` in the others, is encrypted as a
transport message of Noise and sent in a frame.

vetflow sends `start` first.

| Field | Holds |
| --- | --- |
| `run_id`, `task` | Which task this is |
| `attempt` | The number of this attempt, from 1 |
| `params` | The parameters of the run |
| `inputs` | The outputs of the tasks before it, by name |
| `failures` | Why each of those tasks failed, by name, when some did |
| `secrets` | The secrets that the task declares, by name |

The program can then send any number of these.

| `type` | Fields | Meaning |
| --- | --- | --- |
| `log` | `line` | A line for the log of the attempt |
| `step` | `name`, `request` | It reached a step, whose answer may be stored |

It ends with one of these, and then closes the socket and exits. On Windows it waits
before that until vetflow closes the pipe, because Windows drops what nobody has read yet
when a program goes.

| `type` | Fields | Meaning |
| --- | --- | --- |
| `output` | `value` | The output of the task, any JSON |
| `error` | `message`, `fatal`, `retry_after` | The attempt failed, and is retried if there are retries left |

`fatal` and `retry_after` are optional. With `fatal` as `true` there is no other attempt,
and `retry_after` is how many seconds the next one waits, in place of the delay of the
task.

A program that exits before either one has failed the attempt too. What it writes to
stdout and stderr goes to the log.

## Steps

After `step`, the program waits for one of two answers.

- `recorded`, with `answer`, when an earlier attempt already made this call. The program
  uses that answer and does not call.
- `call`, without fields, when nobody did. The program makes the call and tells how it
  went.

| `type` | Fields | Then |
| --- | --- | --- |
| `called` | `answer`, `usage` | vetflow stores the answer and sends it back as `recorded` |
| `call_failed` | `error`, `usage` | vetflow stores why and sends nothing |

Wait for that `recorded` before going on, since only then is the answer safe. `usage` is
optional. It has `input_tokens` and `output_tokens`, and `cost` if you know it, and it
counts for the [budgets](budgets.md) of the task. A program makes one step at a time.
When a budget has no room for the call, vetflow ends the attempt and closes the socket.

`request` is whatever decides the answer, such as the model and the prompt. A later
attempt that reaches the same step with another request is told to call again.

## Changes to the protocol

A program must ignore the fields that it does not know. New optional fields may appear
in version 2. A new `type` of message that vetflow sends on its own, or a different
meaning for one that exists, only comes with a new version, and a program that does not
offer that version keeps working with the old one.
