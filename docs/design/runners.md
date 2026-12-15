# Runners

> Only `inline` exists today. The `process` runner is tracked in
> [#9](https://github.com/ptylabs/vetflow/issues/9) and
> [#10](https://github.com/ptylabs/vetflow/issues/10).

A runner decides where the body of a task executes. Today every task is
`inline`, a Python function or a Rust closure in the same process as the flow.
That is the fastest option and has no isolation at all, since the task can
reach everything the process can.

| Runner | Runs | Use |
| --- | --- | --- |
| `inline` (today) | The Python or Rust function, in process | Most tasks |
| `process` | Any executable; JSON messages over an authenticated channel | Shell, Node, Go, legacy scripts |
| `wasm` (later) | A WebAssembly component, sandboxed | Untrusted or agent-generated code |
| `container` (later) | An OCI image | Heavy or isolated environments |

```python
notify = vf.process("notify", cmd=["node", "notify.js"], depends_on=[publish])
```

A `process` task talks to vetflow over a channel opened with a Noise
handshake, receives its secrets through an inherited file descriptor and
starts with an empty environment. [Security](../security.md#8-handshake-and-channels)
describes the channel, and `vetflow-shim` will wrap programs that have no
vetflow SDK.
