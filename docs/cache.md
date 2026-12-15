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
task becomes `done` straight away with that output, and its history says
`cache hit`. Otherwise it runs, and when it succeeds its output
is stored under the key. A failed attempt stores nothing.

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
Large outputs make the store grow, which is one more reason to write big data
to a file or a table and return where it is. Pruning old runs and outputs is
tracked in [#56](https://github.com/ptylabs/vetflow/issues/56), and keeping
large outputs outside the store in
[#48](https://github.com/ptylabs/vetflow/issues/48).

Two projects never share cached outputs, even when both have a flow and a
task with the same name and the same inputs.
