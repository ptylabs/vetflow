# Runners

> `inline`, `process` and `wasm` work today.
> [Tasks in other languages](../programs.md) shows how to use them from Python, and
> this page has the details, with the names of Rust.

A runner decides where the body of a task executes. Most tasks are `inline`,
a Python function or a Rust closure in the same process as the flow. That is
the fastest option and has no isolation at all, since the task can reach
everything the process can.

| Runner | Runs | Use |
| --- | --- | --- |
| `inline` | The Python or Rust function, in process | Most tasks |
| `process` | Any executable, talking JSON over an authenticated channel | Shell, Node, Go, legacy scripts |
| `wasm` | A WebAssembly component, sandboxed | Untrusted or agent-generated code |
| `container` (later) | An OCI image | Heavy or isolated environments |

## Process tasks

```rust
use vetflow::{Process, SecretRef, Task};

let notify = Task::process("notify", Process::new("node").arg("notify.js").dir("/srv/app"))
    .after(["publish"])
    .secret("token", SecretRef::env("SLACK_TOKEN"));
```

The program starts with stdin closed and an empty environment, which on
Windows still has `SystemRoot`. Unless `.dir()` says otherwise, it runs in a
new empty folder that is deleted when the attempt ends. `.env(name, value)` sets a variable, but secrets never go
there. Everything the program writes to stdout or stderr goes to the
attempt's log, which `vetflow logs` shows. The command is part of the task's
version, so changing it runs the task again instead of answering from the
cache.

The program talks to vetflow on file descriptor 3, a socket that only it
inherits. On Windows it is a named pipe with a random name that takes a single
connection, already made when the program starts and given to it as its stdin.
vetflow first sends the run's public key and a token that is valid
for this attempt only. The program then opens a Noise handshake towards that
key and presents the token, and only after the handshake do the inputs and
the secrets travel, encrypted. The program answers with log lines and ends
with its output or an error. [Security](../security.md#8-handshake-and-channels)
describes what it protects, and [The protocol of programs](../protocol.md) has every
message, to write a client in another language.

A program that does not complete the handshake within five seconds, presents
another token or speaks no common protocol version fails the attempt with a
reason that starts with `handshake`, and the task is not retried, since
another attempt would fail the same way. A program that cannot be started
fails the same way. Once the handshake is done, errors are retried like any
other.

## Limiting what a program can reach

A program can read every file of the user and connect anywhere, like any
other program the user starts. `.allow()` changes that. The program, and
those it starts, can then reach only what is listed, the folder it was given
for the attempt and the programs and libraries of the system.

```rust
use vetflow::{Allow, Process, Task};

let resize = Task::process(
    "resize",
    Process::new("/srv/app/resize")
        .dir("/srv/app")
        .allow(Allow::new().read("photos").write("thumbnails")),
);
```

`read` lets it read and run a file or everything in a folder, and `write` also
lets it change them. A relative path starts at the folder of `.dir()`, which
is not itself readable unless you list it, with `read(".")` for example.
`network` lets it connect to any host, and `host` to those you name, as the
next section explains. Everything it may use has to exist when
the task starts, and `TMPDIR` points to the folder of the attempt, which it can
always write to. The list is part of the task's version.

A program found through `PATH` outside the folders of the system needs its own
folder in the list, and so does a language installed in the home of the user.

When the system cannot enforce the list, the task fails without starting the
program, and it is not retried. It never runs with less than it asked for.

| | Linux 6.2 or later | macOS and Windows |
| --- | --- | --- |
| Files that are not listed | Cannot be read, changed or run | The task does not start |
| Network without `host` or `network` | No connection, in or out | The task does not start |
| Hosts that are not listed with `host` | Cannot be reached, nor can anyone connect to the program | The task does not start |
| Local sockets, such as those of the desktop or Docker | Always denied | The task does not start |
| Memory and environment of other programs | Cannot be read | The task does not start |
| Signals to other programs | Denied from Linux 6.12 on | The task does not start |

Limit: the program can still see whether a path exists and change the
permissions of files that belong to the user. With `network` it reaches every
host, this machine included. Memory
and processor time have no limit besides the task's `timeout`.

## Limiting the hosts

`.host("api.example.com:443")` lets the program open https connections to that
host and port. Call it once for each host. The names have to match exactly, so
a subdomain needs an entry of its own.

```rust
Process::new("/srv/app/agent").allow(Allow::new().host("api.example.com:443"))
```

vetflow starts a small proxy for the attempt and tells the program where it is
in `HTTPS_PROXY`. curl, Python and Node 24 follow it without doing anything,
and other clients may need to be told to. The proxy looks up the names, since
the program cannot. Every connection that the program opens ends in the proxy,
whatever address it asked for, so one that ignores the proxy gets nowhere. The
log of the attempt has a line for each host that was refused.

Limit: only https connections work, or others that a client opens with
`CONNECT`. The proxy sees which host is asked for and not what is sent, so a
listed host can receive anything the program knows. It also trusts what the
name of a listed host points to, even if that is this machine.

## Programs that know nothing about vetflow

Most programs will not speak the channel themselves. `vetflow shim` does it
for them. It opens the channel, runs the program after `--` and gives it one
JSON document on stdin, with `run_id`, `task`, `attempt`, `params`, `inputs`,
`failures` and `secrets`. Whatever the program prints to stdout, as JSON, is
the task's output, and printing nothing means `null`. Its stderr goes to the
log, and an exit status other than 0 fails the attempt, which is retried like
any error.

```rust
let total = Task::process(
    "total",
    Process::new("vetflow")
        .args(["shim", "--", "node", "total.js"])
        .env("PATH", "/usr/local/bin:/usr/bin:/bin"),
)
.after(["extract"]);
```

```js
// total.js
let text = "";
process.stdin.on("data", (chunk) => (text += chunk));
process.stdin.on("end", () => {
  const { inputs } = JSON.parse(text);
  console.error(`adding ${inputs.extract.length} rows`);
  console.log(JSON.stringify(inputs.extract.reduce((a, b) => a + b, 0)));
});
```

The shim comes with the `vetflow` command, from `cargo install vetflow-cli`
or `pip install vetflow`. The program inherits the shim's environment, which
is the empty one of the task plus what `.env()` sets, so `PATH` usually needs
setting for the shim to find `node` or `python`.

A Rust program can speak the channel itself with
`vetflow::channel::connect_inherited`, and then send log lines and its
output as messages without a shim in between. `Channel::step` gives it
[steps](../steps.md) too, so a retry does not repeat the calls that an earlier
attempt already made. It makes one step at a time. A program behind the shim has
no way to make a step yet.

Limit: a message on the channel, such as the inputs or the output, can be up to 64 MiB.

## WebAssembly components

A `wasm` task runs a WebAssembly component. It reaches no files, no network
and no other program unless you say so, and that is the same on Linux, macOS
and Windows. This is the runner for code you do not trust, such as what a
language model wrote.

```sh
cargo add vetflow --features wasm
```

```rust
use vetflow::{Allow, Task, Wasm};

let total = Task::wasm(
    "total",
    Wasm::new("total.wasm")
        .allow(Allow::new().read("data"))
        .max_memory(64 << 20),
)
.after(["extract"]);
```

The feature is off by default because the runtime brings about a hundred
crates and makes the build longer.

The component is an ordinary command for WASI 0.2, so nothing in it has to
know about vetflow. It gets the same JSON document on stdin as a program
behind `vetflow shim`, and what it prints to stdout, as JSON, is the output of
the task. Its stderr goes to the log, and an exit status other than 0 fails the
attempt. In Rust that is a normal `main`, built with
`cargo build --release --target wasm32-wasip2`.

`.allow()` takes the same list as a process. The paths have to be folders. The
component finds each one under the path you wrote, and a relative one starts at
the current folder of the program that runs the flow.

The hosts work on every system and in another way than with a process. The
component asks for something through `wasi:http`, and vetflow makes the request
when the host and the port are on the list, with the certificates that the
machine trusts. The component never opens a connection or looks up a name, and
the log says what was refused. A request without TLS, such as one to a model on
this machine, needs its port on the list, as in `localhost:11434`. Only
`network`, which allows every host, also lets it open sockets.

It may use 512 MiB of memory unless `max_memory` says otherwise, and the
`timeout` of the task stops it even in the middle of a computation. The first
attempt also compiles the component, which counts towards that time. The
component is read when the task is made and its contents are part of the
version of the task, so a new build is not answered from the cache.

A component makes [steps](../steps.md#in-a-webassembly-component) by importing an
interface of vetflow, so a retry does not repeat its calls.

Limit: manifests cannot declare these tasks.
