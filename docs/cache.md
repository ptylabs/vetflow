# The cache

Some steps are slow or cost money, such as downloading a month of data,
calling a paid API or asking a language model. When their inputs have not
changed, running them again gives nothing new. A task marked with
`cache=True` keeps its output, and a later run that reaches the same task with
the same inputs takes the stored output instead of running it.

```python
@vf.task(cache=True)
def download(month: str) -> str:
    path = f"data/{month}.csv"
    fetch_to(path, f"https://example.org/archive/{month}.csv")
    return path
```

```rust
Task::new("download", |ctx| async move { /* ... */ }).cache(true)
```

The cache is off by default, because reusing an output is only right for a
task whose output depends on nothing but what vetflow can see.

## The cache key

Before a cached task runs, vetflow builds a key from

- the project and the flow
- the task's name and version
- the outputs of the tasks it depends on
- every run parameter, including the ones this task does not use
- the sources of its secrets and their versions, never their values

If an earlier run of the same flow stored an output under the same key, the
task becomes `done` straight away with that output. Its history says
`cache hit`, and `vetflow show` marks it with `hit` in the CACHE column. The
run keeps its own copy of the output, sealed with its own key, and the cache
points at that copy from then on, so deleting the earlier run does not empty
the cache. Otherwise it runs, and when it succeeds its output is stored under
the key. A failed attempt stores nothing.

Since every run parameter is part of the key, a run with `city="Madrid"` and
one with `city="Paris"` never share a cached output, even for a task that does
not read the city. Keep run parameters to what really changes the work.

## Versions

The version stands for the task's code, so that editing a task stops the old
outputs from being reused. In Python it is a hash of the function's source,
taken when the module is imported, so a change to the body of the function is
enough. The helpers the function calls are not part of the hash. When one of
them changes in a way that changes the output, give the task a version by
hand.

```python
@vf.task(cache=True, version="2")
def summarize(articles: list[Article]) -> str:
    return build_summary(articles)  # build_summary changed
```

Rust closures cannot be hashed, so in Rust the version is `"1"` unless set
with `.version("2")`, and changing the body of a cached task needs a new
version to take effect.

## What to cache

Cache a task when the same inputs always give an output you are happy to
reuse.

- **Downloads of data that does not change**, such as an archive of a past
  month. The archive of the current month does change, and is better left
  uncached or given the day as a parameter.
- **Expensive transformations** of cached inputs, which then stay cached for
  free.
- **Calls to a language model** whose answer you want to keep, so that a
  rerun of the flow after a later failure does not pay for them again.

Do not cache a task whose work is its side effect, such as writing to a
database or sending an email. A cache hit skips the body, so the write or the
email would not happen again even when you wanted it to.

## Where cached outputs live

A cached output is one of the outputs in the store, kept by the hash of its
content, so two tasks that produce the same value share one copy. Entries do
not expire, and a store keeps every cached output until the file is deleted.
`vetflow prune` deletes old runs and the outputs only they used, but it keeps
the cache whole, as [Watching and steering runs](cli.md#cleaning-up-old-runs)
explains.

## Large outputs

Every output is kept in the store, so an output of many megabytes grows the
file by that much on every run that produces something new. vetflow still
stores it, and the task succeeds, but an output over 1 MB gets a note in its
history, such as `large output of 2.0 MB kept in the store, write big data to
a file and return its path`, and a warning in the log.

Large data belongs in a file, a table or an object store, with the task
returning where it put it, such as a path, a URL or a row id. The
[Large files](etl/large-files.md) chapter shows the pattern. With the cache,
that reference needs care. A cache hit returns the reference stored the first
time without running the task, so whatever it points to has to still be
there. Two habits keep it safe.

- Put something that identifies the content in the name, such as the day or
  the hash of the inputs, as in `orders-2026-12-01.json`, so a different input
  never reuses an old file by mistake.
- Do not delete those files while the cache can still return them. When they
  have to go, give the task a new `version` so it runs again and writes them
  anew.

vetflow does not store files for you. Where large data should live depends on
where it goes next, a local folder, a bucket or a database, and a store of
files kept by vetflow would be one more place to keep in step with the cache
and with `prune`. A task that writes the file itself, under a name it chooses,
stays simple and works with any of them.

Two projects never share cached outputs, even when both have a flow and a
task with the same name and the same inputs.
