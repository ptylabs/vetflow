# Secrets

Almost every pipeline needs a key or a password, for an API, a database or a
bucket. The usual ways to pass one around, as a run parameter, in an output or
in an error message, would write it to the store, where anyone who can read
the file would find it. vetflow has a type for secrets that never reaches the
store, and a way for a task to say where its secrets come from.

## Declaring a secret

```python
@vf.task(secrets={"api_key": vf.secret.file("~/.config/weather/api_key")})
def fetch(city: str, api_key: vf.Secret) -> list[float]:
    return call_the_api(city, key=api_key.expose())
```

The task names each secret and its source. It receives the secret in the
parameter of the same name, as a `vf.Secret`, and `expose()` gives the value
to the code that needs it. There are three sources.

- `vf.secret.env("WEATHER_KEY")` reads an environment variable of the process
  that runs the task.
- `vf.secret.file("~/.config/weather/api_key")` reads a file that holds only
  the secret, with `~` standing for the home folder. A trailing newline is
  ignored.
- `vf.secret.keyring("weather", "api_key")` reads an entry of the operating
  system's keyring, by its service and account. [The
  keyring](#the-keyring) below says how to create one.

In Rust the task declares it with `.secret(name, source)` and reads it with
`ctx.secret(name)`.

```rust
Task::new("fetch", |ctx| async move {
    let key = ctx.secret("api_key")?;
    let temps = call_the_api(&ctx.params["city"], key.expose()).await?;
    Ok(json!(temps))
})
.secret("api_key", SecretRef::file("/home/me/.config/weather/api_key"))
```

A file is the better choice for a service. Environment variables of a process
can be read by other processes of the same user, and they are easy to leak
into a log or a child process by accident. A file can be readable only by its
owner, with `chmod 600`.

## The keyring

The keyring is the Keychain on macOS, the Credential Manager on Windows and
the Secret Service on Linux, which GNOME and KDE provide. It keeps the secret
encrypted while you are logged out, so it suits a personal computer better than
a file. A server or a container rarely has one, and there a file is the better
choice.

Create the entry once with the tool of your system, which asks for the value.
These store the account `api_key` of the service `weather`.

```sh
# Linux, with the libsecret tools
secret-tool store --label="weather" service weather username api_key
# macOS
security add-generic-password -s weather -a api_key -w
# Windows
cmdkey /generic:api_key.weather /user:api_key /pass
```

In Rust the source is `SecretRef::keyring("weather", "api_key")`, and it needs
the `keyring` feature, which is on by default. A build without it fails the
attempt with an error that says so.

A locked keyring may ask for its password, and on macOS the first read of an
entry created with another tool asks whether Python may use it, where
"Always Allow" stops it from asking again. Only the task that needs the secret
waits, and its `timeout` counts that time too. A program that runs with nobody
at the screen, such as a service, cannot answer, so there a file is the safer
choice. `VETFLOW_KEYRING=off` does not
affect this source. That setting is about where vetflow keeps the [master
key](store.md#the-master-key) of the store, and a task that names the keyring
asks for it on purpose.

## What vetflow does with it

The value is read when each attempt starts, so a key rotated on disk is
picked up by the next attempt without restarting anything. If the variable is
not set, or the file or the entry cannot be read, the attempt fails with an
error that names the source and not the value, and retries apply.

While the task runs, the value lives only in memory, and it is wiped when the
attempt ends. A `vf.Secret` prints as `Secret([redacted])`, so logging it by
mistake shows nothing useful. Before the task's output or error is stored,
every occurrence of the value is replaced by `[redacted]`, so an exception
that quotes a URL with the key in it, or an output that echoes it, does not
leak it either.

## Secrets and the cache

The cache key of a task includes the source of each secret and its version,
never the value. Rotating a key does not make old cached outputs stale on its
own. When the new key should give a new result, say so with a version.

```python
vf.secret.env("WEATHER_KEY", version="2026-12")
```

```rust
SecretRef::env("WEATHER_KEY").version("2026-12")
```

## What it does not protect against

Secrets keep keys out of the store, the history and the command line output.
What does reach the store, such as outputs, logs and error messages, is
encrypted with a key of the run, as [the store chapter](store.md#the-master-key)
explains, so a value that slips past the redaction is not in plain text either.
Secrets do not isolate the task. A task body runs in the same process as the
flow, so it can read every secret of every task, and anything the process can
reach. The value can still leak through what the task does with it, such as
sending it to the wrong host. [Security](security.md) describes the threat
model and the further protections that are designed, such as tasks in separate
processes.
