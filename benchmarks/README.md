# Benchmarks

These time what vetflow and other systems add to a flow, with tasks that do nothing. Every
system runs the same three flows, one with a single task, one with 20 tasks where each waits
for the one before, and one with 200 tasks that run up to 16 at a time and a last one that
waits for them all.

```sh
python3 benchmarks/compare.py
python3 benchmarks/chart.py
```

It needs [uv](https://docs.astral.sh/uv/) and Docker, and the machine should have nothing
else to do meanwhile. The first command writes the seconds of each run to
[results.json](results.json), and the second draws the chart of the README from them.

## Results

| System | 1 task | 20 in a row | 200 in parallel |
| --- | ---: | ---: | ---: |
| vetflow, SQLite | 22 ms | 51 ms | 62 ms |
| DBOS, Postgres | 15 ms | 54 ms | 248 ms |
| vetflow, Postgres | 25 ms | 82 ms | 253 ms |
| DBOS, SQLite | 20 ms | 109 ms | 1.4 s |
| Prefect, server with SQLite | 54 ms | 94 ms | 2.8 s |
| Temporal, development server | 75 ms | 621 ms | 2.8 s |
| Dagster, one process | 229 ms | 699 ms | 5.2 s |
| Airflow, Postgres | 1.8 s | 19.0 s | 15.3 s |

Measured on 2026-12-27 on an AMD Ryzen 7 8745HS with an NVMe disk, with the vetflow that
follows 0.8.0, DBOS 3.9.0, Temporal 1.38.0 for Python, Prefect 3.9.8, Dagster 1.13.35 and
Airflow 3.4.1.

## How each one runs

Each flow runs once to warm up and then five times, with a second of rest before each run.
The numbers are medians. Everything runs on one machine with its state on the same
disk, and Postgres and the others keep the settings they come with.

- **vetflow** runs inside the program that asks, with its store in a file or in Postgres.
- **DBOS** does too. Its steps are part of one function that Postgres or SQLite remembers.
- **Temporal** uses the development server of its Python library, with its state in a file.
  A production server is another program and may be faster or slower.
- **Prefect** has its own server running, with SQLite, which is what it starts with.
  It tells the server about its tasks in the background, so a run may end before all of
  them are written down.
- **Dagster** runs the flow in one process, which does one task at a time but starts no
  others. Its other ways to run one start a process for each task.
- **Airflow** is `airflow standalone` with its state in Postgres. It starts a process for
  each task. Its time goes from when the run is queued until it ends, as its database says,
  so its command line does not count.

## What they do not say

A task that takes a minute takes a minute in all of them. These numbers matter when a flow
has many short tasks, or when someone waits for it.

They say nothing about many machines working together, which is what the servers of Airflow
and Temporal are made for. The time of a disk write also changes from one machine to
another and from one hour to the next, so compare numbers of the same round only.
