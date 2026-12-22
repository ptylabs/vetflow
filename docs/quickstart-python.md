# Python quick start

This page builds a small flow, runs it, breaks it and fixes it, which covers
most of what vetflow does today. It takes about ten minutes.

## Install

vetflow needs Python 3.11 or newer.

```sh
pip install vetflow
```

This also installs the `vetflow` command, which inspects and controls runs.
If it is not on your path, `python -m vetflow` runs the same command.

## A first flow

Save this as `flow.py`.

```python
import os
import sys
import time

import vetflow as vf


@vf.task(cache=True)
def fetch(city: str) -> list[float]:
    print(f"fetching {city}...")
    time.sleep(2)  # pretend this is a slow API
    return [12.5, 14.0, 9.5, 11.0]


@vf.task(retries=2)
def average(fetch: list[float]) -> float:
    return sum(fetch) / len(fetch)


@vf.task
def report(city: str, average: float) -> str:
    if os.environ.get("BREAK_REPORT"):
        raise RuntimeError("the report service is down")
    return f"{city}: {average:.1f} degrees on average"


flow = vf.Flow("weather", [fetch, average, report])

if __name__ == "__main__":
    if len(sys.argv) > 1:
        result = vf.resume(flow, sys.argv[1])
    else:
        result = vf.run(flow, city="Madrid")
    print(result)
    result.raise_for_failure()
    print(result.outputs["report"])
```

Each task is a plain function. `average` has a parameter called `fetch`, so it
receives the output of the `fetch` task and runs after it. `city` is not the
name of a task, so it comes from the run, from `vf.run(..., city="Madrid")`. A
run parameter that no task reads, or that has the name of a task, is refused
before the run starts, since it would otherwise be ignored without a word.
The type hints are checked too. If `average` expected a string instead of a
list of numbers the run would not start, and if `fetch` returned something else
than its hint says the task would fail right there, with a message that says so.
`raise_for_failure` stops the script with an error when the run did not
succeed.

## Run it

```sh
python flow.py
```

```text
fetching Madrid...
Report(01M9QQ73X6ASTNCWZFTEVRAEYC succeeded, 3 done)
Madrid: 11.8 degrees on average
```

Run it again. It finishes at once and does not print `fetching`, because
`fetch` is cached and nothing it depends on changed. Pass another city, or
edit the body of `fetch`, and it runs again.

## Look at what happened

```sh
vetflow runs
vetflow show 01M9QQ73
```

`runs` lists the runs, newest first. `show` takes a run id, or any prefix of
it that is not ambiguous, and lists the tasks with their state, the state
before it, the attempt and the timing. `vetflow task <run>/<task>` shows the
full history of one task. Every command accepts `--json`.

## Break it and fix it

Make `report` fail.

```sh
BREAK_REPORT=1 python flow.py
```

```text
Report(01M9QQ7600WE62G7YGN0552WNR failed, 2 done, 1 failed)
Traceback (most recent call last):
  ...
vetflow.RunFailed: run 01M9QQ7600WE62G7YGN0552WNR failed at report, see `vetflow show 01M9QQ7600WE62G7YGN0552WNR`
```

`fetch` and `average` are done and keep their outputs. `report` failed, and
`vetflow task 01M9QQ76/report` shows why, `RuntimeError: the report service
is down`. Once the cause is fixed, ask for a retry and resume the run.

```sh
vetflow retry 01M9QQ76/report
python flow.py 01M9QQ7600WE62G7YGN0552WNR
```

```text
Report(01M9QQ7600WE62G7YGN0552WNR succeeded, 3 done)
Madrid: 11.8 degrees on average
```

Only `report` ran again. The same happens if the process dies or you press
Ctrl-C halfway through a run. `vf.resume` with its id carries on from the last
state that was stored.

## Keep it running

To fetch the weather every six hours, give the flow a schedule and hand it to
`vf.serve` instead of calling `vf.run`.

```python
flow.schedule("10 */6 * * *", tz="Europe/Madrid", params={"city": "Madrid"})

if __name__ == "__main__":
    vf.serve([flow])
```

`vf.serve` blocks. It starts a run whenever a schedule comes due, and it also
finishes any run of these flows that was left halfway, for example by a
process that was killed. Ctrl-C or SIGTERM stops it cleanly, giving running
tasks up to ten seconds to end. It prints what it does to stderr, such as each
schedule that fires and each run it continues. To have it started at boot and restarted if it
dies, register it once with `vetflow register -- python flow.py` and see
[The supervisor](supervisor.md) for `vetflow service install`.

## Secrets

A task that needs an API key declares where the key comes from, and receives
it in the parameter of the same name.

```python
@vf.task(secrets={"api_key": vf.secret.file("~/.config/weather/api_key")})
def fetch(city: str, api_key: vf.Secret) -> list[float]:
    return call_the_api(city, key=api_key.expose())
```

`vf.secret.env("WEATHER_KEY")` reads it from an environment variable instead.
The value is read again for every attempt, it prints as `[redacted]`, and it is
removed from the task's outputs and errors before they are stored, so it never
ends up in the store. The source and an optional `version` are part of the
cache key, the value is not.

## What next

- [Tasks and flows](tasks.md) explains how parameters, outputs and type hints
  connect the tasks of a flow.
- [Failures and retries](failures.md), [The cache](cache.md) and
  [Crashes and resume](durability.md) look at each option of `@vf.task` and
  what vetflow does when something goes wrong.
- [Schedules and the daemon](scheduler.md) and [The supervisor](supervisor.md)
  cover keeping flows running on a server.
- [Watching and steering runs](cli.md) covers the `vetflow` command.
