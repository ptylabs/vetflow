# Extract

Most extracts are HTTP calls to someone else's API, and someone else's API is
the least reliable part of any pipeline. It is slow sometimes, down
sometimes, and it limits how often you may call it. This chapter is about
writing extract tasks that cope with that.

## Always set a timeout

An HTTP call without a timeout can wait forever, and a task that waits forever
holds a slot of the flow and never fails, so it is never retried either. Set
a timeout on the client, and a `timeout` on the task as a last resort.

```python
import httpx

client = httpx.Client(timeout=30, headers={"User-Agent": "sales-etl/1.0 (ops@example.org)"})


@vf.task(retries=3, timeout=120)
def rates(day: str) -> dict[str, float]:
    response = client.get("https://api.example.org/rates", params={"date": day})
    response.raise_for_status()
    return response.json()["rates"]
```

The timeout of the task stops waiting for the attempt, but a Python function
cannot be stopped halfway, so it is the client's timeout that actually ends
the call. Many public APIs also ask for a `User-Agent` that says who you are,
and some block clients that do not send one.

## Let retries handle the short outages

`raise_for_status` turns an error response into an exception, which fails
the attempt, and `retries` tries again after `retry_delay`, 200 ms by default,
then twice as long after every further failure. With `retry_delay=5` the waits
are 5 s, 10 s, 20 s and so on, which covers a dropped connection or a server
that restarts.

```python
@vf.task(retries=4, retry_delay=5, timeout=120)
def news(topic: str) -> list[dict]: ...
```

In the newsroom test, Google News answered `429 Too Many Requests` in seven of
the 34 runs of one flow during the night, and every time a later attempt went
through. Each of those failures is in the daemon's log and in the history of
the task, as [Failures and retries](../failures.md) shows.

## Handle rate limits inside the task

A limit that says "wait 30 seconds" is not a short outage. Retries with the
default wait fail the same way and use up the task's attempts in a couple of
seconds. That is what happened with PubMed in the newsroom test, where four
tasks asking at the same time used all their retries within two seconds and
the run had to be retried by hand. A longer `retry_delay` helps, but it waits
the same whatever the server said, and it repeats the whole task. A rate
limit is better handled where the request is made, by waiting as long as the
server asks.

```python
import time


def get_json(url: str, **params) -> dict:
    for pause in (2, 4, 8, 16):
        response = client.get(url, params=params)
        if response.status_code != 429:
            response.raise_for_status()
            return response.json()
        time.sleep(float(response.headers.get("Retry-After", pause)))
    response.raise_for_status()
```

vetflow's retries then remain for the failures that are not about the limit.

Better still is not to hit the limit at all. Find the limit in the API's
documentation and stay under it. A flow whose tasks call the same API in
parallel shares one limit, so they have to count together. In one process a
lock and a timestamp are enough. Several processes, such as several daemons or
a daemon and a manual run, need a counter they all see, such as a key in
Redis or a row in a table.

```python
import threading

_lock = threading.Lock()
_last_call = 0.0


def wait_turn(per_second: float) -> None:
    """Spaces the calls of this process to at most `per_second` a second."""
    global _last_call
    with _lock:
        wait = _last_call + 1 / per_second - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        _last_call = time.monotonic()
```

PubMed allows three requests a second without a key. With four tasks calling
it in parallel, a limiter that only counted calls per second let bursts of up
to six through at the edge between two seconds, and those got the 429s.
Spacing the calls evenly, and asking for one a second, removed them.

## Pages

An API that pages its results is best read in one task that loops over the
pages until there are no more, so the task's output is the complete set or
nothing.

```python
@vf.task(retries=3)
def trials(condition: str, folder: str) -> str:
    rows, token = [], None
    while True:
        page = get_json(TRIALS_URL, condition=condition, pageToken=token, pageSize=100)
        rows.extend(page["studies"])
        token = page.get("nextPageToken")
        if not token:
            break
    return save_json(rows, Path(folder) / f"trials-{condition}.json")
```

A failure on page 40 then repeats pages 1 to 39. When that is too costly, the
task can keep the pages it already has on disk and skip them on the next
attempt, which is the same idea as resuming a download in
[Large files](large-files.md). One task per page only makes sense when the
number of pages is known before the run starts.

## Keys

An API key is a secret, and it belongs in the task's `secrets`, never in a run
parameter or a module-level constant that could end up in an output or an
error message.

```python
@vf.task(retries=3, secrets={"api_key": vf.secret.file("~/.config/sales-etl/nasa_key")})
def asteroids(day: str, api_key: vf.Secret) -> list[dict]:
    return get_json(NEOWS_URL, start_date=day, end_date=day, api_key=api_key.expose())
```

If the key ends up in an exception, as happens when a client puts the whole
URL in its error message, vetflow replaces it with `[redacted]` before the
error is stored. [Secrets](../secrets.md) explains the rest.

## Cache what does not change

A response that will be the same next time, such as last month's exchange
rates or a finished day of an archive, is worth caching, so a rerun of the
flow after a later failure does not ask for it again.

```python
@vf.task(cache=True, retries=3)
def rates(day: str) -> dict[str, float]: ...
```

A response that changes, such as today's leaderboard or the latest news, must
not be cached, or every run would see the first answer forever. When in
doubt, put the date in the run parameters, so the cache can only ever return
an answer for that same date.
