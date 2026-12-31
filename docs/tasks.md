# Tasks and flows

A task is one step of work that vetflow runs, records and can repeat or skip.
A flow is a set of tasks and the dependencies between them. This chapter
explains how to declare both, how values travel from one task to the next,
and what a run gives back. The chapters after it look at each thing a task
can ask for, such as retries, the cache or secrets.

## A task is a function

In Python, a task is a plain function with the `@vf.task` decorator. The
decorator does not change the function, which can still be called and tested
like any other. It only records it so that a flow can use it.

```python
from dataclasses import dataclass

import vetflow as vf


@dataclass
class Row:
    name: str
    valid: bool


@vf.task(cache=True)
def extract(path: str) -> list[Row]:
    return read_rows(path)


@vf.task
def clean(extract: list[Row]) -> list[Row]:
    return [r for r in extract if r.valid]


flow = vf.Flow("clean-rows", [extract, clean])
report = vf.run(flow, path="rows.csv")
```

vetflow looks at the names of a task's parameters to decide where each value
comes from.

- A parameter named like another task of the flow receives that task's
  output, and makes the task wait for it. `clean` has a parameter called
  `extract`, so it runs after `extract` and gets its rows.
- A parameter named like one of the task's secrets receives the secret, as
  [Secrets](secrets.md) explains.
- Any other parameter is a run parameter. It comes from the keyword arguments
  of `vf.run`, here `path="rows.csv"`, or from the parameters of a schedule,
  and it keeps its default value when the run does not give one.

A task is named after its function. `@vf.task(name="clean_rows")` gives it
another name, and that is the name other tasks use for the parameter. The
same function can become several tasks with different names, which is handy
for a family of similar steps.

```python
def fetch_speed(speed: str) -> list[dict]:
    return get_json(f"https://example.org/leaders/{speed}")


fetch_blitz = vf.task(lambda: fetch_speed("blitz"), name="fetch_blitz")
fetch_rapid = vf.task(lambda: fetch_speed("rapid"), name="fetch_rapid")
```

## Values and types

Values travel between tasks as JSON, and they are stored as JSON too. A task
can return anything that converts to JSON, which includes numbers, strings,
lists, dictionaries, dataclasses and pydantic models. JSON has no NaN or
infinity and the store keeps integers to 64 bits, so a float that is NaN or
infinite, or an integer beyond 64 bits, fails the task with a `ValueError`
instead of being stored as something else. Sets come back as lists and dates
as ISO text, unless a type hint turns them back.

Type hints are the contract between tasks. With a hint, each input is checked
against it and turned back into the declared type, so `clean` gets `Row`
objects and not dictionaries. Each output is checked against the return hint
before it is stored. A mismatch fails the task with a `TypeError` that says
where, such as `output at 0.valid: Input should be a valid boolean, unable to
interpret input`, unless the task has `vf.schema()`, which turns it into a
rejection that `vf.repair` can act on, as
[Checking outputs](verification.md)
shows. Without hints, a task takes and returns plain JSON values.

A hint can ask for more than a type with `Annotated`, as pydantic does. A
parameter `amount: Annotated[int, pydantic.Field(gt=0)]` fails the task when it
gets 0.

The hints are also compared with each other before the run starts, so that two
tasks that disagree do not find out after an hour of work. If `extract`
returns `list[Row] | None` and `clean` takes `list[Row]`, the run is refused
with a `ValueError`.

```text
task `clean` cannot read what `extract` gives it, which is null where it needs a list
```

Everything the first task may return has to be readable by the second. Taking
`Row | None` for a `Row`, or reading two fields of a larger object, is fine. A
parameter that can be `None` because its task may not have succeeded, as with
`vf.any_of` or a `run_if`, has to say so in its hint.

Only what can never work is refused, and what is not certain is left for the
run. Text that has to become a number is one case, since `"5"` can be read as
an `int` and `"five"` cannot. Fields with an alias, and those with a validator
or a serializer of their own, are not compared either.

Because every output is stored, outputs should stay small, in the order of
what you would put in one database row or a small JSON document. A large
dataset is better written to a file or a table by the task, with the task
returning where it put it, as [Shaping the flow](etl/shape.md) shows. An
output over 1 MB gets a note in the task's history, as
[Large outputs](cache.md#large-outputs) explains.

## A shell command

A command that you would type in a terminal is a task in one line, with its retries,
its cache and its place in the flow like any other.

```python
dump = vf.shell("dump", "pg_dump shop | gzip > shop.gz", retries=2)

report = vf.shell(
    "report",
    'python report.py --day "$day" --rows "$count"',
    reads=["day", count],
    depends_on=dump,
)
```

What the command prints is the output of the task, as text and without the line breaks
at the end. That and what it writes to stderr go to the log. A later task can take the
output with a parameter `report: str`, or as an `int` when the command prints a number. An exit
status other than 0 fails the attempt, and the reason has the last line of stderr.

```text
the command ended with exit status 1 in sh on linux: psql: error: database "shop" does not exist
```

`reads` lists the tasks and the run parameters that the command needs, and each one is
an environment variable with its name. Text goes as it is, `None` leaves the variable
unset and anything else goes as JSON. Keep the quotes around `"$day"` and do not build the
command with an f-string, because the shell would then run whatever the value says.

The command has the environment of the flow and runs in its folder. `env` adds
variables, and `folder` runs it somewhere else. A command of several lines stops at the
first one that fails. In a pipe only the last program counts, as in any
shell, so `pg_dump` above can fail unnoticed. When that matters, call a script for bash that
begins with `set -o pipefail`.

You do not say which shell to use. vetflow takes the one that every system of its kind has,
`sh` on Linux and macOS and `cmd` on Windows, and not the one of your terminal, so a flow
does the same for everyone on that system. The programs are another matter. Windows has no
`grep`, and `sed` takes other options on macOS than on Linux. That is why the log begins with
where the command ran and what it was, which is also what you need to run it again by hand.

```text
sh on linux x86_64, in /srv/shop
$ rg --count ERROR app.log
```

When a program is missing, the task fails without retries.

```text
the command ended with exit status 127 in sh on linux: sh: 1: rg: not found.
A program it needs is not installed on this machine, or not in the PATH
```

On Windows the reason has what `cmd` says about it, but the task does use its retries, because
the exit status is the one of any other error. The system is part of the version of the
task, so in a shared store a result from Linux is not reused on Windows.

A timeout or a cancel kills the shell and what it started, without a chance to clean
up. The text of the command is part of the version of the task, but not the scripts it calls,
so give the task another `version` when one of them changes and it has the cache on.

A command cannot receive [secrets](secrets.md), since the other programs of the same user
can read its environment. Use [`vf.process`](programs.md) for a program that needs one. It
also starts with an empty environment, and it can be limited in what it reaches.

On Windows the variables are written as `%day%`. `cmd` puts the value in the text before
reading it, so quotes do not protect you from a value that somebody else wrote. A timeout
stops `cmd` there, but not the programs it started.

In Rust it is `Task::shell`, which takes the text alone or a `Shell` with the rest.

```rust
let report = Shell::new(r#"python report.py --day "$day""#).reads(["day"]);

let flow = Flow::new("sales")
    .task(Task::shell("dump", "pg_dump shop | gzip > shop.gz").retries(2))
    .task(Task::shell("report", report).after(["dump"]));
```

Limits: the output is kept in memory while the command runs, so one that prints gigabytes
should write a file and print its path. On Linux a value of more than 128 KB does not fit in a
variable, and the task fails and says so.

## One task per element of a list

Often the amount of work is only known once the run is going, such as one
download per station or one summary per file found. A loop inside a task works,
but one failure then repeats everything, and nothing is cached per element.
`map` runs a task once per element of the list that an earlier task returns.

```python
@vf.task
def stations() -> list[str]:
    return ["madrid", "oslo", "lima"]


@vf.task(retries=3, cache=True)
def fetch(station: str) -> dict: ...


@vf.task
def report(fetch: list[dict]) -> str: ...


flow = vf.Flow("weather", [stations, fetch.map(over=stations), report])
```

Each element is an instance of `fetch`, with its own state, retries, timeout,
verifiers, approval and cache entry. `report` gets the list of their outputs,
in the order of the stations, once they have all ended. An empty list gives an
empty list. Instances count against `max_parallel` like any other task, and a
run that resumes does not repeat those that had finished.

The element goes to the only parameter that is not another task, a secret or
`vf.Feedback`. When the function also reads run parameters, `item` says which
one it is, as in `fetch.map(over=stations, item="station")`. The other tasks it
depends on arrive whole, as usual.

Instances are named by position, `fetch[0]`, `fetch[1]` and so on. With `key`,
a function that takes the element and returns text, they get a name that says
more.

```python
fetch.map(over=stations, key=lambda station: station)    # fetch[madrid]
```

Two elements with the same key fail the task. Names are part of the history
that can be read without the [master key](security.md#3-encryption-at-rest),
so a key must not hold private data, such as an email address.

When an instance fails, the others carry on, and once they have all ended
`fetch` fails too. `vetflow retry <run>/fetch[oslo]` runs that one again, and
`vetflow retry <run>/fetch` every one that did not succeed. A flow that can do
without some of them says how many with `tolerate`.

```python
fetch.map(over=stations, tolerate=2)
```

Up to two instances may then fail or be cancelled, each after its own retries.
`fetch` still succeeds, with a note in its history, and their outputs are left
out of the list that `report` gets. From then on those failures are final,
since `report` may have read the list. A new run tries them again, and with the
cache it repeats only them.

A task that needs to know what is missing asks for it with a parameter
annotated with `vf.Failures`, or reads `ctx.failures` in Rust. It has each
instance that did not succeed with its state and reason.

```python
@vf.task
def report(fetch: list[dict], failures: vf.Failures) -> str:
    # failures is {"fetch[oslo]": "failed: ConnectionError: no answer"}
    ...
```

Those reasons are part of the cache key of `report`, so it runs again when
other stations fail, even if the list looks the same. `vetflow runs` and
`vetflow show` mark the run as `succeeded (1 failed)`.

The instances of one run are limited to 10,000 in total, so that a list that
grew by mistake does not become a hundred thousand calls to an API.
`vf.Flow(..., max_instances=...)` changes the limit, and a list that would pass
it fails its task before any instance runs. A mapped task cannot have `run_if`.

In Rust the same thing is `Task::map`.

```rust
Task::new("fetch", |ctx| async move {
    let station: String = ctx.input("station")?;
    Ok(json!(download(&station).await?))
})
.map(
    Map::over("stations", "station")
        .key(|station| Ok(station.as_str().unwrap_or_default().to_owned()))
        .tolerate(2),
)
```

## Tasks that add tasks

A list is enough when all the work is known at once. An agent decides its next
steps while it works, so a task can also add others to the run with
`ctx.spawn`, where `ctx` is a parameter annotated with `vf.Context`.

```python
@vf.task
def plan(goal: str, ctx: vf.Context) -> None:
    for step in agent.plan(goal):
        ctx.spawn(do_step, step)


@vf.task(spawned_by=plan)
def do_step(step: str) -> str: ...


@vf.task
def report(do_step: list[str]) -> str: ...


flow = vf.Flow("agent", [plan, do_step, report])
```

Each call makes an instance of `do_step`, named `do_step[0]`, `do_step[1]` and
so on, that behaves like the instances of a mapped task. It has its own state,
retries, verifiers and cache entry, and `report` gets the list of their
outputs in the order they were spawned. When nothing is spawned the list is
empty. The other tasks that `do_step` depends on arrive as usual, and `item`
and `tolerate` mean the same as in `map`, given in `@vf.task(...)`.

The instances start once `plan` has succeeded, after its verifiers and its
approval if it has any. Until then they are only recorded, so whoever has to
approve the plan can see its steps with `vetflow show` and what each one was
given with `vetflow task`. If the plan is rejected its steps never run, and
if an attempt of `plan` fails, the next one starts from nothing.

A spawned task can always spawn more of itself, which is how an agent goes one
step at a time and decides each one from what the last one found.

```python
@vf.task(spawned_by=plan)
def do_step(step: str, ctx: vf.Context) -> str:
    result = agent.act(step)
    if result.next_step:
        ctx.spawn(do_step, result.next_step)
    return result.text
```

`spawned_by` also takes a list when several tasks spawn the same one. If one of
them fails, those that others spawned still run, but `do_step` ends `skipped`
until the failed one is retried.

The instances count against the same limit of 10,000 per run as mapped ones,
so a loop that never ends fails its task instead of filling the store. A task
that spawned others is not kept in the cache, because its output alone would
not bring them back, while their own outputs are cached as usual. A task
cannot wait for what it spawns or read its result, and one that runs as an
outside program cannot spawn.

In Rust the task is declared with `Task::spawned`.

```rust
let plan = Task::new("plan", |ctx| async move {
    for step in agent_plan(&ctx.params).await? {
        ctx.spawn("do_step", step)?;
    }
    Ok(Value::Null)
});
let do_step = Task::new("do_step", |ctx| async move {
    let step: String = ctx.input("step")?;
    Ok(json!(act(&step).await?))
})
.spawned(Spawned::by(["plan"], "step").tolerate(2));
```

## Waiting for an event

Some work goes on somewhere else for hours or days, such as a payment that has to be
confirmed or a job in another system. `vf.wait_for` is a task that waits for the
other side to say so with an event, and its output is the data of that event.

```python
@vf.task
def charge(order_id: int) -> str: ...


@vf.task
def ship(paid: Payment) -> None: ...


paid = vf.wait_for("payment", key=charge, timeout=timedelta(days=2), name="paid")
flow = vf.Flow("order", [charge, paid, ship])
```

```rust,ignore
let payment = WaitFor::event("payment").key("charge").within(two_days);
flow.task(Task::wait_for("paid", payment).after(["charge"]))
```

The event is sent with `vetflow event`, `vf.send_event` or `Store::send_event`, to the
project of the flow, like those that [start a flow](scheduler.md#runs-that-an-event-starts).

```sh
vetflow event payment --key ch_1204 --data '{"total": 80.5}'
```

`key` tells apart the runs. It names a task or a run parameter, here the task that
returned the number of the charge, and only an event sent with that same key counts.
Without it the task takes any event of that name. Two runs that wait for the same one
both receive it, and within a run each event is for one task.

While nothing else can go on, the run is `waiting` and no process holds it. `vf.run`
returns it like that, a daemon goes on with it once the event arrives, and
`vetflow show` says what it waits for and until when. An event that arrives before the
task gets to wait is received too, as long as it was sent after the run was created,
or after the event that started the run.

With `timeout` the task fails when no event was sent in that time, even if no process
was running when it passed. `vetflow retry` begins the wait again. Verifiers work as
in any task, and with `on_reject=vf.retry(3)` an event that they reject is left aside
and the task waits for the next one, up to three times. A task that waits cannot have
retries of its own, a pool or a cache entry, and it cannot be mapped.

## Waiting until something is ready

Often nobody sends an event, and the only way to know is to look from time to time. A
file that another team leaves, a row in a table and a job in the API of somebody else
are like that. `vf.wait_until` makes a task out of a function that looks, and calls it
until it finds something.

```python
@vf.wait_until(every=30, timeout=timedelta(hours=6))
def export(day: str) -> str | None:
    file = Path("inbox") / f"{day}.csv"
    return str(file) if file.exists() else None


@vf.task
def load(export: str) -> int: ...
```

```rust,ignore
let wait = WaitUntil::every(Duration::from_secs(30)).within(Duration::from_secs(6 * 3600));
flow.task(Task::wait_until("export", wait, |ctx| async move {
    let day = ctx.params["day"].as_str().unwrap_or("today");
    let file = format!("inbox/{day}.csv");
    Ok(std::fs::exists(&file)?.then(|| json!(file)))
}))
```

What the function finds is the output of the task. In Python a result that is false in an
`if`, such as `None`, `False` or an empty list, means that it is not ready yet, so a zero
that has to count goes inside something else. In Rust that is `None` and nothing else.

Between one call and the next the task is `waiting` and takes none of the places of
`max_parallel`. While nothing else can go on, a daemon leaves the run, which any other
can take, and goes on with it when it is time to look again. If that is within a few
seconds it keeps it. `vf.run` stays until the end, because without a daemon nobody else
would look. `vetflow show` says until when the task waits and when it looks next.

The time of `timeout` begins with the first call and goes on while no process runs. When
it is up the function gets one last chance, and then the task fails. `vetflow retry`
begins again. An exception is an error of the task, which its `retries` are for, and so
is a call that takes more than ten minutes. None of them gives the task more time.

The history has when the task began to wait and what it found, and not each time it
looked. That is why the function cannot make [steps](steps.md) or spawn tasks. A
[replay](replay.md) takes what the old run found, since the file may be gone by then.

To start a whole run when a file arrives,
[a schedule can watch for it](scheduler.md#runs-that-a-file-starts).

## Flows

```python
flow = vf.Flow("daily-report", [extract, clean, load], max_parallel=4)
```

A flow has a name, a list of tasks and a limit on how many of them run at the
same time, four by default. vetflow orders the tasks by their dependencies,
and starts every task whose dependencies are done, up to that limit. Two
tasks that do not depend on each other can run at the same time.

A task that has to wait for another one without using its output names it in
`depends_on`.

```python
@vf.task(depends_on=[create_table])
def load(clean: list[Row]) -> int: ...
```

`flow.to_mermaid()` returns the flow as a Mermaid graph, which GitHub, GitLab
and this site draw, so the shape of a flow can go straight into a README or a
pull request. In Rust it is `Flow::to_mermaid`, and both give the same text.
For a flow of `create_table`, `extract`, `clean` and `load` it prints this.

```text
graph TD
    create_table
    extract
    clean
    load
    extract --> clean
    clean --> load
    create_table --> load
```

```mermaid
graph TD
    create_table
    extract
    clean
    load
    extract --> clean
    clean --> load
    create_table --> load
```

The flow is checked before anything runs. Two tasks with the same name, a
dependency on a task that is not in the flow, a cycle, or a run parameter
that a task needs and the run does not give, are all errors raised by
`vf.run` before the run is created.

Every flow belongs to a project, the name in the nearest `pyproject.toml`
unless given with `project=`. [Projects and the store](store.md) explains
what the project is for.

A plain task function runs on its own thread while it holds the Python
interpreter. Several tasks can wait on the network or a database at the same
time, but pure Python computation runs one task at a time.

A task can also be an `async def` function, mixed with plain ones in the same
flow. Every async task of the process runs on one shared event loop, on a
thread of its own, so a flow that makes many slow network calls does not need
a thread for each of them. Inputs, outputs, retries and the cache work as for
plain tasks. A timeout or a cancellation cancels the coroutine, so cleanup in
a `finally` block runs.

```python
@vf.task(retries=3, timeout=30)
async def fetch(url: str) -> str:
    async with httpx.AsyncClient() as client:
        response = await client.get(url)
        response.raise_for_status()
        return response.text
```

Async tasks are worth it when the work is mostly waiting, as with HTTP calls,
database queries or language models. Blocking code inside an `async def`,
such as `time.sleep` or a library without async support, stops every other
async task while it runs, so that kind of work belongs in a plain task.

### What a task knows about its run

A parameter annotated with `vf.Context` receives the run the task is part of.
It has the id of the run in `ctx.run_id`, the name of the task in `ctx.task`
and the number of the attempt, from 1, in `ctx.attempt`. They help to name a
temporary file or to follow a call in the logs of another service. An output
that depends on them changes from run to run, so a task with a cache should not
return them.

### Stopping a long function

Python cannot stop a plain function halfway. After a timeout or a cancel the
task ends straight away, but the function goes on in the background until it
returns, and what it returns is thrown away. A long loop can look at
`ctx.cancelled` and leave early.

```python
@vf.task(timeout=600)
def resize(photos: list[str], ctx: vf.Context) -> int:
    for done, photo in enumerate(photos):
        if ctx.cancelled:
            return done
        make_thumbnail(photo)
    return len(photos)
```

## A flow inside another one

A flow that is useful by itself, such as one that cleans some sales and writes
a report, can be a task of a larger one. `as_task` takes the task inside it
whose output is the output of the whole.

```python
@vf.task
def clean(sales: list[Sale], least: float = 0) -> list[Sale]: ...


@vf.task
def write(clean: list[Sale], title: str) -> str: ...


report = vf.Flow("report", [clean, write])


@vf.task
def send(report: str) -> None: ...


weekly = vf.Flow("weekly", [sales, report.as_task(output=write), send])
vf.run(weekly, title="Week 1")
```

The run parameters of the inner flow are found by name, like those of a task.
`sales` is a task of `weekly`, so `clean` gets its output, and `title` is not,
so it comes from `vf.run`. `params` gives them something else, which is how one
flow serves several times. A task stands for its output, and anything else is
the value itself.

```python
madrid = report.as_task(
    output=write, name="madrid", params={"sales": madrid_sales, "title": "Madrid"}
)
```

The inner tasks join the same run as `report/clean` and `report/write`. They
start once `report` could, and `report` ends when all of them have. It fails if
one of them fails, and it is skipped if the task that gives its output is.
There is one history and one run to resume, and every command of the
[CLI](cli.md) works on them. `vetflow cancel <run>/report` stops everything
inside, `vetflow retry <run>/report` repeats what did not succeed in it, and
`vetflow retry <run>/report/write` a single task.

`max_parallel` and `max_instances` hold for both flows. A flow that never makes
more than two requests at a time still keeps to two inside another one, and its
tasks count for the limit of the outer flow too. The tasks that use the cache
share it with the runs of the inner flow by itself, as long as they are in the
same project.

A flow used as a task takes dependencies and
[conditions](conditions.md) in `depends_on`, but no `run_if`. Retries, timeouts,
the cache, secrets and verifiers go on the tasks inside it. Its schedules are
not used. It cannot be mapped over a list either.

In Rust the same thing is `Task::flow`, whose `params` takes a function that
makes the params of the inner flow from the outputs of the tasks before it and
the params of the run. Without it the inner flow gets the params of the run.

```rust
Task::flow("report", report, "write")
    .after(["sales"])
    .params(|inputs, params| {
        Ok(json!({ "sales": inputs["sales"], "title": params["title"] }))
    })
```

## Running a flow

`vf.run(flow, **params)` creates a run, executes it to the end and returns a
report. It does not raise when a task fails, since a failed run is a normal
outcome that the report describes.

```python
report = vf.run(flow, path="rows.csv")
if not report.ok:
    print(report.run_id, report.state, report.tasks)
```

| Field | Holds |
| --- | --- |
| `run_id` | The id of the run, which the `vetflow` command accepts |
| `state` | `succeeded`, `failed`, `cancelled`, `waiting` or `paused` |
| `tasks` | The state of every task, by name |
| `outputs` | The outputs of the tasks that finished, by name |
| `ok` | Whether the run succeeded |

When a script should stop on a failed run, `report.raise_for_failure()`
raises `vf.RunFailed`, whose message names the run and the tasks that failed,
and does nothing when the run succeeded. Printing a report gives one line
with the run id, its state and how many tasks ended in each state.

`vf.run` only raises when it cannot run the flow at all. A mistake in the flow or
its parameters is a `TypeError` or a `ValueError`, and a run id that is not in the
store is a `LookupError`. `vf.StoreError` says that the store cannot be reached or
read, and `vf.RunBusy` that another process is already executing the run. Those two
are also `RuntimeError`, so a script that caught that before still does.

`vf.run` does not hold a run that has to wait for someone. A run paused from
the command line comes back as `paused` once its running tasks finish, and a
run whose tasks wait for a person comes back as `waiting`. `vf.resume`
continues either one after `vetflow resume` or the decision. The run
parameters are stored with the run, so they must convert to JSON.
`vf.resume(flow, run_id)` continues a run that stopped halfway, with the
parameters it started with, and Ctrl-C while `vf.run` waits leaves the run
ready to be resumed. [Crashes and resume](durability.md) covers this in
detail.

## Limits shared between runs

`max_parallel` limits the tasks of one run. Some limits belong to something
that many runs use, such as an API that allows two calls at a time or a
database that should not see more than four heavy queries. A pool holds that
limit, and every task that names it takes one of its slots while it runs.

```python
aemet = vf.pool("aemet-api", slots=2)


@vf.task(pool=aemet, retries=3)
def fetch(station: str) -> dict: ...
```

```rust
Task::new("fetch", fetch).retries(3).pool(Pool::new("aemet-api", 2))
```

The slots are shared by every run, flow and process that uses the same store,
and what identifies a pool is its name. A task goes by the number of slots its
own code gives, so keep the pool in one place and import it.

A service that limits how often it is called needs `starts` in place of `slots`,
or both. No more than that many attempts start in any minute, or in any `per`
seconds.

```python
openai = vf.pool("openai", slots=4, starts=50)
```

```rust
Pool::new("openai", 4).and_rate(50, Duration::from_secs(60))
```

When a service answers that it was called too often and says how long to wait,
pass that on. The next attempt waits that long in place of the `retry_delay` of
the task, which needs `retries` left.

```python
if answer.status_code == 429:
    raise vf.RetryAfter(float(answer.headers["Retry-After"]))
```

In Rust it is `TaskError::retry_after(message, delay)`.

A task that finds no free slot stays `pending`, and `vetflow show` says which
pool it waits for. That wait does not count against its `timeout`. Runs take
turns, so one with a thousand tasks in a pool does not hold back another one
until it ends. A slot is free again when the attempt ends, however it does.
When its process dies, the slot is freed once nobody has renewed the run for 30
seconds. Answers from the cache take no slot, and a task has left its own by the
time its verifiers run.

A task that makes many calls should not hold a slot from beginning to end. It
can take a turn for each call instead, inside [its step](steps.md), so an
answer that is already stored takes none.

```python
@vf.task
def translate(ctx: vf.Context, pages: list[str]) -> list[str]:
    def ask(page: str) -> str:
        with ctx.turn(openai):
            return call_model(page)

    return [ctx.step("ask", partial(ask, page), request=page) for page in pages]
```

`async def` tasks use `async with ctx.turn_async(openai)`, and in Rust
`ctx.turn(&openai).await?` holds the slot until its result is dropped. Waiting
for a turn does not count against the `timeout` either, though it does against a
[budget](budgets.md) of time. Take one turn at a time, since a call that waits
while it holds the last slot of the same pool never gets another.

[Judges](verification.md#judges) often ask the same service as the tasks they
check. `vf.judge(..., pool=openai)` makes each question wait for its turn like
any other call, and a verifier in Rust does it with `check.turn(&openai).await?`
inside its step.

## Task states

| State | Meaning |
| --- | --- |
| `pending` | Waiting for its dependencies, a free slot or the wait before a retry |
| `running` | An attempt is executing |
| `done` | Finished, and its output is stored. A task with verifiers is `done` while they check it |
| `verified` | Done, and every verifier passed |
| `waiting` | Done, and waiting for a person to approve or reject the output, or not done and waiting [for an event](#waiting-for-an-event) or [until something is ready](#waiting-until-something-is-ready) |
| `failed` | Its last attempt failed or was rejected, and it has no attempts left |
| `skipped` | A task it needs did not finish, or it runs [only sometimes](conditions.md) and this was not one of them |
| `cancelled` | Stopped by a user |

A run is `running`, `paused`, `waiting`, `stuck`, `succeeded`, `failed` or
`cancelled`. A `paused` run goes on once someone resumes it, and a `waiting`
run once a person decides on a waiting task or its event arrives. One is `stuck` when
[a daemon could not go on with it](durability.md#when-a-run-cannot-go-on). No process holds
any of the three in the meantime. Every
change of state is stored with its time, its reason and who caused it, so the
previous state and the full history of any task are always available.
[Watching and steering runs](cli.md) shows how to read them.

## In Rust

In Rust, a task is a named async closure registered on a flow. It reads the
outputs of its dependencies from the context, as any type that implements
`Deserialize`, and returns a JSON value.

```rust
let flow = Flow::new("etl")
    .task(Task::new("extract", |_| async { Ok(json!([4, 8, 15])) }))
    .task(
        Task::new("clean", |ctx| async move {
            let rows: Vec<i64> = ctx.input("extract")?;
            let min = ctx.params["min"].as_i64().unwrap_or(5);
            Ok(json!(rows.into_iter().filter(|r| *r > min).collect::<Vec<_>>()))
        })
        .after(["extract"]),
    );

let report = Engine::new(default_store()?).run(&flow, json!({ "min": 5 })).await?;
```

`after` declares the dependencies, since a closure has no parameter names to
read them from. The context also carries the run parameters in `ctx.params`,
the run id, the task name and the attempt number. Any error converts into a
task error with `?`, and `TaskError::msg` builds one from a message.
`Engine::run` returns a `RunReport` with the same fields as the Python report,
and `Engine::resume` continues a run.

A task can also declare the JSON Schema of what it returns and of what it
reads. With [schemars](https://docs.rs/schemars) both come from the Rust types.

```rust
let flow = Flow::new("etl")
    .task(Task::new("extract", extract).returns(schema_for!(Vec<Row>)))
    .task(
        Task::new("load", load)
            .after(["extract"])
            .reads("extract", schema_for!(Vec<Row>)),
    );
```

A flow where the two cannot match is refused before anything runs, with a
message such as ``task `load` cannot read what `extract` gives it, which at
`[].id` is a string where it needs an integer``. Reading only some fields of a
larger object is fine. Each thing the first task may return has to be
readable, so an output that can be null needs an `Option` on the other side,
and so does the output of a task that may not have succeeded, as with
`after_any` or a `run_if`. An input that no task declares is not checked. The
output itself is not compared with its schema while the flow runs, unless the
task uses [`Task::schema`](verification.md).

A task body must not block. While it runs synchronous work without reaching
an `await`, it holds a runtime thread, the other tasks of the run wait, and the
reservation that marks the run as alive is renewed late. Heavy synchronous
work, such as parsing a large file or compressing data, goes through
`ctx.blocking`, which runs it on a thread meant for blocking and turns a panic
into a task error.

```rust
Task::new("parse", |ctx| async move {
    let path: String = ctx.input("download")?;
    let rows = ctx.blocking(move || parse_csv(&path)).await?;
    Ok(json!(rows))
})
```

Blocking code cannot be interrupted. On a timeout or a cancel the task ends
straight away, but the thread keeps running until the closure returns. A long
closure can take a clone of `ctx.cancel` and stop early when
`is_cancelled()` turns true.

## Options

| Option | Meaning |
| --- | --- |
| `name` | The task's name, the function's name unless set. |
| `cache` | Reuse a stored result when the cache key matches. |
| `retries`, `retry_delay`, `timeout` | Retry on error, waiting `retry_delay` before the first retry (0.2 seconds unless set) and twice as long after each further failure, and fail after a time limit. The two are in seconds or a `timedelta`. |
| `pool` | A slot that the task takes while it runs, or a limit on how often it starts, see [Limits shared between runs](#limits-shared-between-runs). |
| `budget` | What all its attempts may use together, see [Limiting what a run spends](budgets.md). |
| `version` | Replaces the hash of the code in the cache key. |
| `secrets` | Keys and passwords the task receives, see [Secrets](secrets.md). |
| `depends_on` | Tasks that must finish first without passing their output, and conditions for tasks that [run only sometimes](conditions.md). |
| `run_if` | When the task runs, given how its dependencies ended, see [Tasks that run after a failure](failures.md#tasks-that-run-after-a-failure). |
| `runner` | A program or a WebAssembly component that does the work, see [Tasks in other languages](programs.md). |
| `verify`, `on_reject` | Verifiers that check each output before it counts, and what a rejection does, see [Checking outputs](verification.md). |

In Rust each option is a method of `Task`, as in `.cache(true)`,
`.retries(3)`, `.retry_delay(Duration::from_secs(5))`,
`.timeout(Duration::from_secs(60))`, `.budget(Budget::new().steps(20))`,
`.pool(Pool::new("api", 2))`, `.version("2")`, `.secret(name, source)`,
`.run_if(RunIf::AllDone)`, `.verify(name, check)`
and `.on_reject(OnReject::Repair(2))`. `Task::shell` runs a
[command](#a-shell-command) and `Task::process` a program that
[talks to vetflow](programs.md).
