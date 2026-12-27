# Tasks in other languages

A task can leave its work to another program, written in any language, or to a
WebAssembly component. It is still a task like the others, with its retries, its
cache, its verifiers and its place in the flow. For a command that only has to run, such as
`pg_dump shop`, [`vf.shell`](tasks.md#a-shell-command) is shorter.

```python
import vetflow as vf

@vf.task
def extract() -> list[int]:
    return [4, 8, 15]

@vf.task(runner=vf.process("node", "/srv/app/total.js", env={"PATH": "/usr/local/bin:/usr/bin"}))
def total(extract: list[int]) -> int: ...
```

The function is never called, so its body can be `...`. Its parameters say what the
task reads, as in any task, and its return hint says what the program has to give
back, so an answer in another shape fails the task or, with
[`vf.schema`](verification.md), goes back to it. If you use mypy, disable its
`empty-body` error in these files.

The program knows nothing about vetflow. It reads one JSON document from stdin, with
`params`, `inputs`, `secrets`, `failures`, `run_id`, `task` and `attempt`, and what
it prints, as JSON, is the output of the task.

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

What it writes to stderr goes to the log of the task, and an exit status other than
0 fails the attempt, which is retried like any error. Secrets are declared with
`secrets` as always, each with a parameter of the function, and they only travel in
that document. The environment is empty except for `env`, so nothing of yours reaches
the program by accident, and it runs in a new empty folder unless `folder` names one.

The command is part of the version of the task, so another argument is not answered
from the cache. The file of a script is not, so give the task another `version` when
the script changes.

Programs run on Linux, macOS and Windows. The environment is empty on Windows too, except
for `SystemRoot`, without which hardly any program starts there.

## Code that you do not trust

A program can reach whatever its user can. `vf.allow` changes that, and then it
reaches nothing but what is listed.

```python
agent = vf.process(
    "/srv/app/agent",
    allow=vf.allow(read=["/srv/data"], hosts=["api.example.com:443"]),
)
```

Linux enforces that list, and on a system that cannot the task fails without starting
the program. [Runners](design/runners.md#limiting-what-a-program-can-reach) says what
each system can do.

A WebAssembly component starts from the other side. It has no files, no network and no
other programs on any system, Windows too, so it is the one for code that a language
model wrote.

```python
@vf.task(
    runner=vf.wasm("agent.wasm", allow=vf.allow(read=["data"]), max_memory=64 * 1024 * 1024),
    timeout=30,
)
def agent(extract: list[int]) -> dict: ...
```

The component is an ordinary command for WASI 0.2, which in Rust is a `main` built with
`cargo build --release --target wasm32-wasip2`, and it reads and prints the same JSON.
What it may read or write has to be listed as folders, and a relative one starts where
the flow runs. The `hosts` that it may ask for something get its requests through
`wasi:http`, which is what `fetch` uses in a component written in JavaScript. [`examples/components`](https://github.com/ptylabs/vetflow/tree/main/examples/components)
has one in Rust and one in Python, which `componentize-py` builds. The contents of a
component are part of the version of the task. The first attempt compiles it,
which can take a second or two and counts for the `timeout`.

Limit: neither can receive `vf.Context` or `vf.Feedback`, and
a program behind the shim makes no [steps](steps.md). One that speaks
[the protocol](protocol.md) itself, with `channel=True`, does, and so does
[a component](steps.md#in-a-webassembly-component).

In Rust they are `Task::process` and `Task::wasm`, which
[Runners](design/runners.md) explains.
