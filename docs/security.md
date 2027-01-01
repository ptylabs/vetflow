# Security

vetflow runs code that handles secrets, personal data and LLM traffic, often
written or steered by agents. What a pipeline does and the data it moves must
not be visible outside the places it is meant to reach. Security is built in
layers, each useful alone, using only well-established cryptography.

## Threat model

| Exposure | Example |
| --- | --- |
| Store at rest | The `.db` file or a backup is copied |
| Accidental leaks | An API key ends up in logs, the journal, CLI output or a cache key |
| Process metadata | A secret passed in `argv` is visible to any user through `ps` |
| Telemetry | Traces exported with task inputs and outputs |
| Untrusted code | An agent, a prompt injection or generated code sends data out |
| Impersonation | A process injects messages, or poses as a runner or as another machine |
| Control plane | Someone reaches the daemon and cancels, approves or reads runs |
| Tampering | History or approvals are edited after the fact |
| Supply chain | A compromised dependency or release artefact |

Out of scope: an attacker with root on the host, and `inline` tasks, which
share the process and therefore everything it can reach. The docs and the CLI
say so instead of implying isolation that does not exist.

## Layers

### 1. Secrets

- A `Secret` type that is never serialised, printed, logged or stored. It is
  redacted everywhere and zeroed from memory after use.
- Secrets are resolved when a task starts, from a provider: environment, a
  file or the OS keyring, and later Vault, 1Password or SOPS.
- Cache keys include a secret's *reference and version*, never its value.
- `process` runners receive secrets through an inherited file descriptor, never
  through `argv` or environment variables, and start with an empty
  environment by default.

```python
@vf.task(secrets={"api_key": vf.secret.keyring("openai", "api_key")})
def summarize(docs: list[Doc], api_key: vf.Secret) -> Summary: ...
```

This works today from Python and from Rust. A task declares each secret with
its source and, optionally, a version, and the value is read again for every
attempt.

```rust
Task::new("summarize", |ctx| async move {
    let key = ctx.secret("api_key")?;
    call_model(key.expose()).await
})
.secret("api_key", SecretRef::env("OPENAI_API_KEY").version("2026-12"))
```

If a task puts a secret value in its error or its output, the value is
replaced with `[redacted]` before anything is stored or passed to the next
task. This only catches the value as it is. An encoded or partial copy, for
example in base64, is not recognised, so task code should still avoid
returning secrets at all. `process` tasks receive their secrets on the
channel, after the handshake.

### 2. Short-lived credentials

- **Per-run keys and tokens.** Each run gets its own key pair, and each
  attempt a one-time token, used by the [handshake](#8-handshake-and-channels).
  Providers that support it issue dynamic credentials per run (Vault, cloud
  STS). All of them expire when the run ends.
- **Rotation between runs.** No credential outlives the run that used it.
  Long-lived provider keys are rotated by the provider, and vetflow records
  which version each run used.

### 3. Encryption at rest

The content of every run is encrypted, with no setting to turn it off. The
first run in a store makes a master key, kept outside the store, in the OS
keyring or, where there is none or it refuses, in a file next to the store
readable only by its owner. For a store in Postgres that file is in the data
folder of the user, so the server never has the key. Every run gets its own random data key, sealed
with the master key and stored with the run. Everything is sealed with
XChaCha20-Poly1305, with a random nonce and with what the value is for as
associated data, so a sealed value moved to another run, another output or
another column does not open.

The data key of a run seals its params, its outputs, the lines its tasks log,
the requests, answers and errors of their [steps](steps.md), the reasons in its
history (task errors, retries, the reasons people give), the feedback of its
verdicts and the reason of a pending rejection. The id of an output is its
BLAKE3 hash keyed with a secret of the store, so it tells nothing about the
content and two stores cannot tell that they hold the same data. Each run keeps
its own copy of its outputs, a cache hit included, so no run depends on the key
of another.

Names of projects, flows, tasks, steps and verifiers, labels, ids, states,
attempts, who acted, times, tokens and cost stay readable. They are what
scheduling needs, and they let `vetflow runs`, `show`, `task`, `watch` and
`verify` work on a machine without the key, saying that the content cannot be
read there.

- **Rotation.** `vetflow key rotate` makes a new master key and seals every
  data key with it again without touching the data. A rotation that stops
  halfway finishes the next time the store is opened.
- **Backup.** Losing the master key loses the content of every run.
  `vetflow key backup` writes it to a file readable only by its owner, and
  `vetflow key restore` puts it back after checking that it belongs to the
  store.
- **Crypto-shredding.** `vetflow shred <run>` deletes the data key of a
  finished run, so its content can never be read again while its metadata
  and history stay and still verify. This is how retention and erasure
  requests are met. SQLite overwrites the deleted key and the write-ahead
  log is emptied at once. A Postgres server may still have it in its own
  write-ahead log and backups. A cache entry that pointed at the run becomes a
  miss.

A run that someone [takes to another machine](pull.md) goes with its data key, sealed for
the key of that person, and with its content as it is stored. That key opens this run and
no other. The store that receives it seals it with its own master key, and the master key
and the blob-id key of the first store never leave it. Sealing the content again with a
new key would break the hash chain, which covers the sealed bytes, and the signatures
with it.

What it does not protect against. When the key sits in the file next to the
store, anyone who copies the whole folder has both, so on a machine without a
keyring the protection is only as good as the permissions of that folder. A
copy of the store made before a shred still holds the shredded run's key,
sealed with the master key. A process that holds the master key, which every
process that runs flows does, reads everything. A KMS as the home of the
master key is designed but not built.

### 4. Integrity and audit

- Outputs are addressed by a keyed hash of their content, so a modified
  output no longer matches its id. Checking that takes the run's key.
- The history of each run is a hash chain. A run starts it with the BLAKE3 hash
  of its own record, its project, flow, parameters and creation time. Every
  transition then stores the hash of the one before it together with its own
  columns, the verdicts written with it, people's decisions included, what a
  person asked for when it comes from that, and the steps stored since the one
  before. An approval names the output it is about and counts for no other. The run
  keeps the newest hash as its head. `vetflow verify <run>` or `vetflow verify --all` walks the chain again, reads
  every output back against its id, and names the first transition, verdict,
  step or output that no longer matches. A step stored after the newest
  transition is covered once the next one is written. The chain covers the
  sealed bytes, so it checks without the key, and only the outputs are left
  out.
- What a person asks for, such as an approval, a rejection or a cancellation, is
  signed (Ed25519) with the key of the user who asks. The signature covers the run,
  the task, the output that was approved, the reason and the time. The end of a run
  is signed with the key of the user whose process ended it. `vetflow verify` checks
  both against the keys that this user knows, which are outside the store.

The chain proves less than it may seem. Changing a transition or a verdict,
removing or reordering rows, or deleting the newest transitions of a run is
caught, unless whoever did it also recomputed every hash after the change
and the run's head. That takes knowing how vetflow builds them, but no secret. For
a run that ended the signature closes that gap, since the new head needs a
signature with a key that is known. A forged approval is caught in any run.

A signature proves that somebody with that key made it, and nothing about who was at
the keyboard. Whoever can read the files of a user can sign as them, so it protects
the history from those who can write to the store and not from the user who runs the
flows. A run that has not ended has no signature of its end, so someone who removes
the end of a run and what came before it can make it look unfinished. Who started a
run by hand is a name and is not signed.

With `--host` it is the person who asks that signs, on their own machine. The server
sends what it is about to store, the client checks that it is the same command, run,
task and reason that were asked for, and only then signs it. It cannot check that the id
of an output belongs to what the server showed, so an approval trusts the server that far.

Task logs, control requests that led to nothing and the cache are outside the chain,
and a pruned run leaves no trace at all.

### 5. Isolation and egress

A `process` task can list the files and the hosts it may use, and Linux denies
it the rest. [Runners](design/runners.md#limiting-what-a-program-can-reach)
says what each system enforces. The `container` runner is not built yet.

| Runner | Isolation |
| --- | --- |
| `inline` | None: same process |
| [Shell command](tasks.md#a-shell-command) | None: the environment, the files and the network of the flow |
| `process` | Empty environment (only `SystemRoot` on Windows) and own working directory. With `.allow()`, on Linux, only the files and hosts listed |
| `wasm` | On every system, no files and no network unless given, and a limit on its memory |
| `container` | Rootless, no network unless granted |

```python
limits = vf.allow(read=["data/in"], hosts=["api.openai.com:443"])

@vf.task(runner=vf.process("/srv/app/agent", allow=limits))
def agent_step(task: Step) -> Result: ...
```

### 6. Data labels

A task can label its output, with `pii`, `confidential` or any other text.
The labels follow the data to every task that reads it, and the policies of a
flow say where data with a label may not go. A flow where a task would send it
there does not start, and neither does one where a task reads such data
without saying where it sends it.

```rust
Flow::new("crm")
    .task(Task::new("customers", read_customers).labels(["pii"]))
    .task(Task::new("summary", write_summary).after(["customers"]).sends_to(["openai"]))
    .policy(Policy::deny("pii").to(["openai"]))
```

A task that takes the data out removes the label, and needs a verifier or an
approval for it. The labels of each task are part of the hash chain of the
history and readable without the key. [Where data may go](labels.md) has the
details.

This checks what tasks declare, so it finds mistakes and not a task that lies.
Stopping one that opens a connection it did not declare takes a runner that
controls the network, such as a [`process` task with a list of hosts](design/runners.md#limiting-the-hosts).

The web page of [`vetflow ui`](cli.md#on-a-web-page) shows decrypted content, so it
only listens on the machine itself and only answers a browser that has its key. The
key is new each time, travels once in the address and then in a cookie that scripts
cannot read. What a task wrote is escaped, and the page may load nothing from
elsewhere.

### 7. Telemetry

[Traces for OpenTelemetry](traces.md) are off unless the environment names a
collector, and carry metadata only, which is names, ids, states, times, tokens and
cost. Inputs, outputs, logs and the reasons of failures are never read for them, so
there is nothing to redact. The headers for the collector, which often hold a key,
are treated as secrets.

### 8. Handshake and channels

Every channel between vetflow components starts with the same handshake and
then carries only encrypted, authenticated messages. One protocol, local or
remote: the Noise Protocol Framework (as in WireGuard), pattern `IK`, through
the `snow` crate. [The protocol of programs](protocol.md) has every message of the
first one.

| Channel | Initiator | Responder | Static keys |
| --- | --- | --- | --- |
| Runner | `process` or `container` task | Engine | Engine key per run; task proves itself with an attempt token |
| Remote | `vetflow --host` | `vetflow remote serve` | One per user, each known beforehand by the other side |
| Worker | `vf.work` | `vf.serve` with `workers` | One per user, each known beforehand by the other side |

A run in a file has no one to answer, so `vetflow pack` uses the one-way pattern `X` of
the same framework. The file is encrypted for the key of who receives it, and proves
which key packed it. Whoever steals the identity of the receiver can also read the files
that were packed for it before, since there is no ephemeral key on that side.
`vetflow pull` sends the same inside the channel of `--host`, which does have one.

Runner handshake:

```text
engine   creates a key pair for the run, and a one-time token for the attempt
engine   spawns the task; passes the run public key and the token on fd 3,
         a socket only the task inherits (on Windows its stdin, a named pipe
         with a random name and a single connection)
task  -> hello: ephemeral key, protocol versions, runner kind, token     (encrypted)
engine   checks token (unused, this run/task/attempt, not expired) and versions
engine-> welcome: chosen version                                          (encrypted)
engine-> inputs and secrets, only after the handshake completes
task  -> logs, journal entries, output; every message numbered and authenticated
         channel and token die with the attempt
```

What it guarantees:

- **Mutual authentication.** The task talks to the engine of its own run, and
  the engine only accepts the attempt it started. A reused, expired or
  foreign token fails the handshake.
- **Version negotiation.** Both sides agree on a protocol version before any
  data flows, so runners and engine can be upgraded independently.
- **Integrity and ordering.** Injected, modified, replayed or reordered
  messages are rejected.
- **Forward secrecy.** Ephemeral keys per channel; run keys are discarded when
  the run ends, which is the token rotation between runs.

A failed handshake fails the attempt with a reason that starts with
`handshake` and is not retried automatically. The engine says nothing to a
task it refuses, it closes the socket. Handshakes time out after five seconds.
Failed handshakes are not part of a run's history yet.

On a local pipe the value is authentication, versioning and attempt binding
more than secrecy; between machines it is also the encryption.
Executables that do not embed a vetflow SDK run behind `vetflow shim`, which
performs the handshake and gives the program plain JSON on its own private
stdin and stdout.

Control plane on top of it:

- [`vetflow remote serve`](remote.md) gives other machines the commands of the CLI
  over the same handshake, with a pinned key on each side. It only listens where it
  is told to.
- [Workers](workers.md) are other machines that run tasks. One receives what its tasks
  read and nothing else of the store. It reads the secrets of those tasks itself, so
  they never go over the network, and takes them out of what it sends back. Whoever
  has the key of a worker decides what its tasks return, so a verifier is worth having.
  With `--takes` it only gets the tasks of the names it was given, so a stolen key does
  not open the rest.
- An HTTP API for external tools, if added, uses mutual TLS (rustls).
- Roles: `viewer` (metadata), `reader` (content), `operator` (pause, cancel,
  retry), `approver` (approval gates), bound to the identity key. A viewer is served
  by a process that never reads the master key.
- The key of a user is an Ed25519 key, and the X25519 key of the handshake comes from
  it. So one public key is enough to know someone, both to talk to them and to check
  what they sign.
- An unknown or revoked key gets no answer. Someone who recorded the first message of
  a known one can send it again and get an answer, but cannot read it, and nothing
  runs until the next message, which needs the key.

### 9. Supply chain

- `cargo-deny` runs on every pull request. It fails on a known RustSec
  advisory, a licence outside the allowed list in `deny.toml`, or a crate
  that does not come from crates.io.
- New dependency versions are only used once they have been public for seven
  days, since most malicious releases are found and yanked within that time.
  Cargo applies it through `.cargo/config.toml`, uv through `exclude-newer` in
  `pyproject.toml`, and Dependabot through its `cooldown`. A fix that cannot
  wait is taken with `CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow` for Cargo
  or by updating that one package with `uv lock --upgrade-package` and
  `--exclude-newer-package`.
- Releases are built in CI and published to PyPI and crates.io through trusted
  publishing, so there is no long-lived token to steal. Each file is signed with
  where it was built, and each wheel lists the crates inside it. How to check a
  download is in [Installation](install.md#checking-a-download).

## Building blocks

Only audited, widely used libraries: `secrecy` and `zeroize` for secrets,
RustCrypto `chacha20poly1305` for encryption, `blake3` for hashes, `ed25519-dalek` for
signatures, `snow` for the Noise handshake, `keyring` for the OS keyring,
`rustls` for TLS. No custom
cryptography.

## Rollout

| Milestone | Security |
| --- | --- |
| 1. Core | `Secret`, redaction, secret-free cache keys, descriptor passing, empty environment, runner handshake and protocol v1, metadata-only telemetry, `cargo-deny` |
| 2. Verification | Encryption at rest, crypto-shredding, hash-chained history |
| 3. Dependencies | Data labels and policies |
| 4. Agents | `wasm` runner capabilities, egress allowlists, Landlock |
| 5. Operations | Commands from another machine with identities and roles, signed approvals |

The milestone 1 items are cheap but fix the store, journal and runner protocol
formats, so they cannot be added later without breaking them.
