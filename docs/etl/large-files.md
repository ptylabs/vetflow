# Large files

Some sources are not APIs but archives, a file per day or per month that can
weigh gigabytes. They cannot travel as a task's output, and they take long
enough to download that an interruption halfway is likely. This chapter
follows the Lichess archive from the newsroom test, which grew from 18 MB for
January 2013 to 1.9 GB for January 2017, and one month further on every run.

## Download to disk, return the path

```python
@vf.task(retries=5)
def download(month: str, folder: str) -> str:
    url = f"https://database.lichess.org/standard/lichess_db_standard_rated_{month}.pgn.zst"
    path = Path(folder) / f"{month}.pgn.zst"
    fetch_with_resume(url, path)
    return str(path)
```

The task writes the file and returns its path. The next task opens the path.
The store only ever holds a short string, however big the file is.

## Resume, do not restart

A download that fails at 90% and starts again from zero wastes most of what it
did, and on a slow link it may never finish. HTTP lets a client ask for the
rest of a file with a `Range` header, and most file servers honour it. Write
to a partial file, continue it on the next attempt, check the size at the
end, and only then give the file its final name.

```python
def fetch_with_resume(url: str, path: Path) -> None:
    if path.exists():
        return
    partial = path.with_suffix(path.suffix + ".partial")
    have = partial.stat().st_size if partial.exists() else 0
    headers = {"Range": f"bytes={have}-"} if have else {}
    with client.stream("GET", url, headers=headers, timeout=60) as response:
        response.raise_for_status()
        if have and response.status_code != 206:
            have = 0  # the server ignored the range and sent the whole file
        expected = have + int(response.headers["Content-Length"])
        with partial.open("ab" if have else "wb") as out:
            for chunk in response.iter_bytes(1 << 20):
                out.write(chunk)
    if partial.stat().st_size != expected:
        raise OSError(f"{partial} has {partial.stat().st_size} bytes, expected {expected}")
    partial.replace(path)
```

Each retry now continues where the last attempt stopped, and so does a run
continued after a crash. The rename at the end is atomic on one file system,
so a file under its final name is always complete, and the check at the top
makes a finished download cost nothing the second time.

That last check is also why the task is not marked `cache=True`. A cached
output is a path, and the cache cannot know whether the file is still there.
When the file is deleted, the task should download it again, and a check on
disk does exactly that.

## Process in a stream

Reading a 2 GB file into memory to process it needs more than 2 GB of memory,
and a compressed archive needs many times that. Read it as a stream instead,
and keep only what the output needs.

```python
import zstandard


@vf.task
def openings(download: str, month: str) -> int:
    counts: Counter[tuple[str, str]] = Counter()
    with open(download, "rb") as raw:
        text = io.TextIOWrapper(zstandard.ZstdDecompressor().stream_reader(raw), encoding="utf-8")
        for game in read_headers(text):
            counts[(game["ECO"], game["Speed"])] += 1
    return copy_into_table(month, counts)
```

In the newsroom test this ran at about 187,000 games a second, the same for a
month of 120,000 games as for one of 10 million. The aggregate is what goes
to the database, and the task returns the number of rows it wrote.

In Rust the same loop is synchronous work, and it goes through `ctx.blocking`
so it does not hold up the rest of the run.

```rust
Task::new("openings", |ctx| async move {
    let path: String = ctx.input("download")?;
    let counts = ctx.blocking(move || count_openings(&path)).await?;
    Ok(json!(counts.len()))
})
```

## Clean up in its own task

A downloaded file that is no longer needed should go, or the disk fills up a
month at a time. Removing it in the processing task would mean a retry of that
task has nothing to read. A last task that depends on the processing removes
the file once the data is safely in the database.

```python
@vf.task
def clean_up(download: str, openings: int) -> None:
    Path(download).unlink(missing_ok=True)
```

`openings` is a parameter only so the task waits for it. `depends_on` does the
same when the value is not needed.

## Watch the time a run takes

A run that grows with its data will at some point take longer than the
interval between two runs. In the newsroom test the archive ran every ten
minutes, one month per run. A run took 3 s for January 2013 and 361 s for
January 2017. Splitting those 361 s showed where the time went.

| Month | Size | Total | Download | Processing |
| --- | --- | --- | --- | --- |
| 2013-01 | 18 MB | 3 s | 2 s | 1 s |
| 2015-12 | 758 MB | 236 s | 213 s | 22 s |
| 2017-01 | 1.9 GB | 361 s | 303 s | 57 s |

Processing grew exactly with the data. The download took 85% of the time, at
whatever the link gave, between 3.5 and 8.6 MB/s. Months of 2017 and later
would have gone past the ten minutes. When that happens the daemon skips the
schedule's next occurrence instead of starting a second run, as
[Schedules and the daemon](../scheduler.md#a-run-that-is-still-going)
explains, so nothing breaks, but the pace is set by the network and not by
the schedule.

When a run outgrows its interval, there are three ways out. Process while
downloading, by passing the HTTP stream straight to the decompressor, so the
time is the longer of the two and not their sum. Start the next run when the
last one ends instead of on a clock. Or sample, processing a fixed number of
games per month, which keeps every run the same length at the cost of some
data. The archive used the last one, with a run parameter `max_games` of 12
million.

## Mind the disk

Large files fill disks. Check the free space before a download that may not
fit, and fail the task with a clear message rather than halfway with
`No space left on device`.

```python
if shutil.disk_usage(folder).free < 10 * 2**30:
    raise OSError(f"less than 10 GB free in {folder}, not downloading {month}")
```

The store itself should stay small, since only paths and small results go
into it. In the newsroom test, 49 months and 24 GB of archives went through
in one night, and the whole store, every flow included, was 7 MB in the
morning.
