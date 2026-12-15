# Runners

> `inline` and `process` work today, `process` from Rust only.
> [`vetflow-shim`](https://github.com/ptylabs/vetflow/issues/10), which lets
> any program run as a `process` task, comes next.

A runner decides where the body of a task executes. Most tasks are `inline`,
a Python function or a Rust closure in the same process as the flow. That is
the fastest option and has no isolation at all, since the task can reach
everything the process can.

| Runner | Runs | Use |
| --- | --- | --- |
| `inline` | The Python or Rust function, in process | Most tasks |
| `process` | Any executable, talking JSON over an authenticated channel | Shell, Node, Go, legacy scripts |
| `wasm` (later) | A WebAssembly component, sandboxed | Untrusted or agent-generated code |
| `container` (later) | An OCI image | Heavy or isolated environments |

## Process tasks

```rust
use vetflow_core::{Process, SecretRef, Task};

let notify = Task::process("notify", Process::new("node").arg("notify.js").dir("/srv/app"))
    .after(["publish"])
    .secret("token", SecretRef::env("SLACK_TOKEN"));
```

The program starts with an empty environment, with stdin closed and, unless
`.dir()` says otherwise, in a new empty folder that is deleted when the
attempt ends. `.env(name, value)` sets a variable, but secrets never go
there. Everything the program writes to stdout or stderr goes to the
attempt's log, which `vetflow logs` shows. The command is part of the task's
version, so changing it runs the task again instead of answering from the
cache.

The program talks to vetflow on file descriptor 3, a socket that only it
inherits. vetflow first sends the run's public key and a token that is valid
for this attempt only. The program then opens a Noise handshake towards that
key and presents the token, and only after the handshake do the inputs and
the secrets travel, encrypted. The program answers with log lines and ends
with its output or an error. [Security](../security.md#8-handshake-and-channels)
describes the protocol.

A program that does not complete the handshake within five seconds, presents
another token or speaks no common protocol version fails the attempt with a
reason that starts with `handshake`, and the task is not retried, since
another attempt would fail the same way. A program that cannot be started
fails the same way. Once the handshake is done, errors are retried like any
other.

Limit: the socket is passed as a file descriptor, so `process` tasks run on
Linux and macOS only for now. A message on the channel, such as the inputs or
the output, can be up to 64 MiB.
