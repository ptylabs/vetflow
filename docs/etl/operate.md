# Operating it

An ETL is finished when it has run unattended for a few weeks and its owner
still knows what it did. This chapter covers keeping it running, seeing what
it does, finding out when it fails and fixing it.

## Keep it running

The flows go in one program that serves them, and the supervisor keeps that
program running.

```python
# serve.py
from sales import flow as sales
from rates import flow as rates

sales.schedule("30 6 * * *", tz="Europe/Madrid", params={"folder": "/srv/sales"})
rates.schedule("0 * * * *")

if __name__ == "__main__":
    vf.serve([sales, rates])
```

```sh
vetflow service install                       # once per machine
vetflow register -- .venv/bin/python serve.py # once per project
vetflow ps
```

From then on the project starts at boot, restarts after a crash, and continues
whatever run it was in the middle of. [The supervisor](../supervisor.md)
explains each step. To deploy new code, update the files and run the same
`vetflow register` command again, which stops the old process gently and
starts the new one.

## See what it does

Three places answer most questions.

- **The journal**, `journalctl --user -u vetflow -f`, has a line for every
  schedule that fires, every run that starts and ends, and every failed
  attempt with its error. It is the place to look first.
- **`vetflow runs --project sales`** lists the latest runs and their state.
- **`vetflow show <run>`** and **`vetflow task <run>/<task>`** show a run task
  by task, with every attempt and the reason of each change. `vetflow watch`
  follows one as it goes.

A task that returns a count or a short summary instead of `None` makes
`vetflow task` far more useful, since its output answers "what did it do"
without opening the database.

## Find out when it fails

Give the flow an `on_failure` function that writes to whoever has to know, or
`vf.webhook` with the address of a chat. [Hearing about a run that ended or
waits](../hooks.md) has both. A hook cannot tell you about a run that never began,
so look now and then at when each flow ran last, with `vetflow runs`.

```python
@vf.task
def failed_runs(project: str) -> list[dict]:
    out = subprocess.run(
        ["vetflow", "runs", "--project", project, "--limit", "50", "--json"],
        check=True, capture_output=True, text=True,
    ).stdout
    return [run for run in json.loads(out) if run["state"] == "failed"]


@vf.task
def alert(failed_runs: list[dict]) -> int:
    new = [run for run in failed_runs if not already_reported(run["id"])]
    for run in new:
        send_message(f"{run['flow']} failed, see vetflow show {run['id']}")
        mark_reported(run["id"])
    return len(new)


watchdog = vf.Flow("watchdog", [failed_runs, alert]).schedule("*/15 * * * *", params={"project": "sales"})
```

A failure that a retry fixed does not fail the run, so it does not show up
here. Those are in the journal as warnings, and a source that fails a little
more every week is worth a look before it fails for good.

The same idea feeds a dashboard. The newsroom test had a flow that copied the
state of every run into Postgres each minute, so its web page could chart the
pipeline next to the data. It works, but it was 484 of the night's 600 runs,
which is the kind of polling that run hooks will make unnecessary.

## Fix it

Most failures are a source that was down for longer than the retries lasted.
Once it is back, ask for the task again.

```sh
vetflow retry 01M9VZ/orders
```

The task and everything skipped because of it go back to `pending`, the run
reopens, and the daemon continues it within a second or two. The tasks that
had finished keep their outputs and do not run again.

For a bug in the code, fix it, deploy it by registering again, and then retry
the task. The retried task runs the new code. A cached task whose code changed
does not reuse its old output in Python, because the hash of its source
changed. In Rust, raise its `.version()`.

When a run should not continue at all, for example because its day has to be
loaded differently, cancel it with `vetflow cancel <run>` and start a new run
for that day.

## Keep an eye on the machine

- **Disk.** Downloads and the store grow. Clean up files in their own task, as
  in [Large files](large-files.md), and watch the free space.
- **The store.** Back it up with `sqlite3 store-v9.db ".backup copy.db"`,
  which is safe while runs are writing.
- **Cost.** A flow that calls a paid API, or a language model, should record
  what it spends where someone will see it.
  [Language model steps](llm.md) shows one way.
