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

Four places answer most questions.

- **`vetflow status`** has a line for each flow, with what failed today, what waits for
  someone and what should have run and did not. It is the place to look first.
- **The journal**, `journalctl --user -u vetflow -f`, has a line for every
  schedule that fires, every run that starts and ends, and every failed
  attempt with its error.
- **`vetflow runs --project sales`** lists the latest runs and their state.
- **`vetflow show <run>`** and **`vetflow task <run>/<task>`** show a run task
  by task, with every attempt and the reason of each change. `vetflow watch`
  follows one as it goes.

A task that returns a count or a short summary instead of `None` makes
`vetflow task` far more useful, since its output answers "what did it do"
without opening the database.

## Find out when it fails

Give the flow an `on_failure` function that writes to whoever has to know, or
`vf.webhook` with the address of a chat. [Hearing about a run that ended,
waits or is late](../hooks.md) has both. That does not tell you about a run that never began, so
say how often the flow has to succeed and how long a run may take as well.

```python
flow = vf.Flow(
    "sales",
    [orders, rates, totals, load],
    on_failure=vf.webhook(CHAT),
    succeeds_every=timedelta(hours=26),
    takes_at_most=timedelta(hours=1),
    on_late=vf.webhook(CHAT),
)
```

Each problem is told once, and once more when it is over. The daemon is who notices, so to
hear that the whole machine is down let [something outside miss
it](../hooks.md#a-flow-that-did-not-run-or-takes-too-long).

A failure that a retry fixed does not fail the run, so it does not show up
here. Those are in the journal as warnings, and a source that fails a little
more every week is worth a look before it fails for good.

For a dashboard, the daemon can serve [metrics](../metrics.md) of its flows to
Prometheus.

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
