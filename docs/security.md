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
  file, the OS keyring, and later Vault, 1Password or SOPS.
- Cache keys include a secret's *reference and version*, never its value.
- `process` runners receive secrets through an inherited file descriptor, never
  through `argv` or environment variables, and start with an empty
  environment by default.

```python
@vf.task(secrets={"api_key": vf.secret("keyring:openai")})
def summarize(docs: list[Doc], api_key: vf.Secret) -> Summary: ...
```

### 2. Short-lived credentials

- **Per-run tokens.** Each run gets its own token for the control plane and
  for providers that support it (dynamic credentials from Vault, cloud STS).
  Tokens are scoped to the run and expire when it ends.
- **Rotation between runs.** No credential outlives the run that used it.
  Long-lived provider keys are rotated by the provider, and vetflow records
  which version each run used.

### 3. Encryption at rest

Envelope encryption:

- a **master key** in the OS keyring or a KMS, never in the store;
- a **data key per run**, wrapped by the master key, encrypting outputs, the
  journal and logs with an AEAD cipher (XChaCha20-Poly1305);
- **master key rotation** re-wraps data keys without re-encrypting the data;
- **crypto-shredding**: deleting a run's data key makes its data unreadable,
  which implements retention and erasure requests.

Metadata (names, ids, states, timings, cost) stays readable so the CLI can
inspect runs without the key; showing content requires it.

### 4. Integrity and audit

- Outputs are content-addressed, so a modified output no longer matches its
  hash.
- Transitions and the journal form a hash chain; each entry includes the
  hash of the previous one. `vetflow audit verify <run>` checks it.
- Approvals and manual actions are signed (Ed25519) with the actor's key, so
  "who approved this" can be proven, not just read.

### 5. Isolation and egress

Each runner declares what it may reach; anything not granted is denied.

| Runner | Isolation |
| --- | --- |
| `inline` | None: same process |
| `process` | Empty environment, own working directory; Landlock and seccomp on Linux where available |
| `wasm` | WASI capabilities: no network or files unless granted |
| `container` | Rootless, no network unless granted |

```python
@vf.task(runner=vf.wasm("agent.wasm"),
         allow=vf.Allow(net=["api.openai.com:443"], read=["data/in/"]))
def agent_step(task: Step) -> Result: ...
```

### 6. Data labels

Outputs can be labelled (`pii`, `confidential`, custom). Labels propagate to
every output derived from them, and policies decide where labelled data may
go:

```python
flow.policy(vf.deny(label="pii", to=vf.Allow(net=vf.ANY_EXTERNAL)))
```

A task that would send `pii` data to an external endpoint fails before it
runs. Compliance is checked by the engine, not by discipline.

### 7. Telemetry

OpenTelemetry export carries metadata only: names, ids, states, timings,
cost. Content is opt-in per task and always passes through redaction.

### 8. Control plane

- The daemon listens on a Unix socket owned by its user by default.
- Network access requires mutual TLS (rustls).
- Roles: `viewer` (metadata), `reader` (content), `operator` (pause, cancel,
  retry), `approver` (approval gates).

### 9. Supply chain

- `cargo-deny` and `cargo-audit` in CI: advisories, licences, sources.
- Releases built in CI with provenance attestations, published to PyPI and
  crates.io through trusted publishing (no long-lived tokens), with an SBOM.

## Building blocks

Only audited, widely used libraries: `secrecy` and `zeroize` for secrets,
RustCrypto `chacha20poly1305` and `hkdf` for encryption, `ed25519-dalek` for
signatures, `keyring` for the OS keyring, `rustls` for TLS. No custom
cryptography.

## Rollout

| Milestone | Security |
| --- | --- |
| 1. Core | `Secret`, redaction, secret-free cache keys, descriptor passing, empty environment, metadata-only telemetry, `cargo-deny` |
| 2. Verification | Encryption at rest, crypto-shredding, hash-chained history |
| 3. Dependencies | Data labels and policies |
| 4. Agents | `wasm` runner capabilities, egress allowlists, Landlock |
| 5. Operations | Per-run tokens, daemon mTLS and roles, signed approvals, release provenance |

The milestone 1 items are cheap but fix the store and journal formats, so they
cannot be added later without breaking them.
