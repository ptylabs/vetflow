# Benchmarks

These measure what vetflow and other systems add to a flow, with tasks that do nothing. Every
system runs the same three flows, one with a single task, one with 20 tasks where each waits
for the one before, and one with 200 tasks that run up to 16 at a time and a last one that
waits for them all.

```sh
python3 benchmarks/compare.py
python3 benchmarks/chart.py
```

It needs Linux with systemd, [uv](https://docs.astral.sh/uv/) and Docker, takes about
twenty minutes, and the machine should have nothing else to do meanwhile. The first
command writes the numbers to [results.json](results.json), and the second draws the
charts of the README from them.

## How long they take

| System | 1 task | 20 in a row | 200 in parallel |
| --- | ---: | ---: | ---: |
| vetflow, SQLite | 19 ms | 46 ms | 62 ms |
| DBOS, Postgres | 17 ms | 55 ms | 249 ms |
| vetflow, Postgres | 23 ms | 83 ms | 233 ms |
| DBOS, SQLite | 21 ms | 102 ms | 1.4 s |
| Prefect, server with SQLite | 53 ms | 87 ms | 2.6 s |
| Temporal, development server | 79 ms | 623 ms | 2.8 s |
| Dagster, one process | 235 ms | 696 ms | 5.2 s |
| Airflow, Postgres | 1.8 s | 19 s | 15.9 s |

## What they use

| System | Processes | Memory at rest | Memory at most | CPU at rest | CPU for 200 tasks | Disk for 200 tasks | Packages | Installed |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| vetflow, SQLite | 1 | 21 MB | 23 MB | 0.0 % | 68 ms | 148 KB | 6 | 58 MB |
| DBOS, Postgres | 26 | 155 MB | 166 MB | 1.7 % | 354 ms | 82 KB | 11 | 54 MB |
| vetflow, Postgres | 8 | 75 MB | 77 MB | 0.4 % | 250 ms | 212 KB | 6 | 58 MB |
| DBOS, SQLite | 1 | 81 MB | 88 MB | 0.6 % | 539 ms | 47 KB | 11 | 54 MB |
| Prefect, server with SQLite | 2 | 336 MB | 343 MB | 2.6 % | 4.1 s | 4237 KB | 105 | 229 MB |
| Temporal, development server | 2 | 212 MB | 230 MB | 3.7 % | 2 s | 125 KB | 5 | 177 MB |
| Dagster, one process | 1 | 106 MB | 116 MB | 0.0 % | 2.5 s | 1640 KB | 48 | 113 MB |
| Airflow, Postgres | 64 | 2 GB | 2.4 GB | 5.0 % | 37.2 s | 3654 KB | 136 | 288 MB |

- **Processes, memory and CPU** add up the program, its server and its Postgres, as the
  control groups of Linux count them. Memory leaves out the files that the kernel keeps
  while there is room. At rest means ten seconds without any run.
- **CPU for 200 tasks** is the time of all the cores together for one of the runs with
  200 tasks in parallel. In a system with a server it includes what the server does anyway
  meanwhile.
- **Disk** is what the state grows with each of those runs, logs included.
- **Packages and size** are what `pip install` leaves, without Python, and for Temporal
  the development server that it downloads. Postgres is not in it.

Measured on 2026-12-27 on an AMD Ryzen 7 8745HS with an NVMe disk, with the vetflow that
became 0.8.1, DBOS 3.9.0, Temporal 1.38.0 for Python, Prefect 3.9.8, Dagster 1.13.35 and
Airflow 3.4.1.

## How each one runs

Each flow runs once to warm up and then five times, with a second of rest before each run.
The times are medians. Everything runs on one machine with its state on the same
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
  so its command line does not
  count.

## A whole pipeline

[warehouse](warehouse) is a pipeline that does something, written for Airflow and for
vetflow. It follows the shape of a public DAG that loads a warehouse every day. It looks for
three files, loads 200,000 orders, sets apart those without units, adds up the sales by city
and notes how the day went, also when something failed. Both call the same functions of
[steps.py](warehouse/steps.py), with the same files, and leave the same rows.

```sh
python3 benchmarks/warehouse/measure.py
```

| | vetflow, SQLite | Airflow, Postgres |
| --- | ---: | ---: |
| One run, of which the work alone is 2.9 s | 3.7 s | 7.8 s |
| Memory at rest | 27 MB | 1.3 GB |
| Memory at most | 85 MB | 2 GB |
| Lines of the pipeline, without the steps and the blank ones | 34 | 36 |
| State of a run without one of its files | failed | succeeded |
| From killing everything during the load until the run ends | 3 s | 311 s |

- **Without a file**, both note in the audit that the day failed. Airflow decides the state
  of a run by its last tasks, so an audit that always runs makes it a success. People add a
  last task that fails on purpose to avoid it.
- **After a crash** vetflow sees that the process that had the run is dead, because the
  system dropped its lock on a file, and goes on at once. That only works on the same
  machine, and otherwise it waits 30 seconds. Airflow waits 300 before it takes a task for
  dead. These are the values they come with.
- **Memory** is of a daemon that runs the tasks in its own process. Airflow starts a process
  for each task, which keeps the libraries of one apart from the rest.
- **What Airflow has and vetflow does not** is a page to start and change runs from a browser,
  users with permissions, and ready-made connections to hundreds of services.

Measured on 2026-12-31 on the same machine, with the vetflow that follows 0.8.1 and Airflow
3.4.1 as `airflow standalone`.

## A pipeline that waits for files

[invoices](invoices) follows another public DAG. Each run waits for the file of its day, up
to three minutes, and looks every five seconds. When the file comes it is transformed and
loaded, the analysts get a message, and on Mondays there is also a weekly report. When it
does not come, operations gets a message. Here twenty days wait at once and their files
arrive together, with 20,000 invoices each.

```sh
python3 benchmarks/invoices/measure.py
```

Airflow has several ways to wait. The first column of Airflow is its lightest one, a
sensor with `deferrable=True`, and the second is the sensor as it comes.

| | vetflow, SQLite | Airflow, deferrable | Airflow, as it comes |
| --- | ---: | ---: | ---: |
| Memory while 20 runs wait | 33 MB | 1.8 GB | 2.3 GB |
| Processor while 20 runs wait, of one core | 2% | 15% | 17% |
| From the arrival of the files until the 20 runs end | 5.1 s | 10.1 s | 10.8 s |
| Memory at most | 120 MB | 2.6 GB | 2.7 GB |
| From killing everything until a run ends whose file came meanwhile | 4.8 s | 12 s | 310 s |
| How long a run without a file waits, with that crash in between | 180 s | 189 s | 489 s |
| Lines of the pipeline, without the steps and the blank ones | 28 | 46 | 46 |

- **After a crash** most of the time of vetflow is the wait for its next look. On another
  machine it would first wait 30 seconds, and there the deferrable sensor of Airflow
  should be faster, because its wait is in the database and belongs to no process.
- **The sensor as it comes** is a process that sleeps. When it dies, Airflow takes five
  minutes to notice and then begins the wait again from zero.
- **The results** are the same in all of them, the 360,000 rows, the two Mondays with a
  report and the one message to operations.

Measured on 2027-01-01, on the same machine and with the same versions as the pipeline
above, except that vetflow has the changes made since.

## A monthly pipeline that catches up

[trips](trips) follows a third public DAG. Every month a command downloads a file, a
function adds up what it says, another loads it and a command removes it. A second flow goes
after each month and ranks the zones of a city. Here both load two years of the past, three
months at once and with 30,000 trips in each, while the file of one month is missing. Then
the file appears and the same command is asked again. Last, everything is killed while two
more years are loading.

```sh
python3 benchmarks/trips/measure.py
```

| | vetflow, SQLite | Airflow, Postgres |
| --- | ---: | ---: |
| 23 months and their ranking | 9.7 s | 51.9 s |
| The month that failed, asked again | 1 s | 5.6 s |
| From killing everything until the months left are loaded and ranked | 7.4 s | 48.7 s |
| Memory at most | 29 MB | 2 GB |
| Lines of the pipeline, without the steps and the blank ones | 30 | 40 |

- **The results** are the same in both, the 48 months and the ranking, and no downloaded file
  is left behind.
- **Airflow takes one backfill at a time** for each DAG, and notices up to half a minute later
  that one has ended. The measurement waits for that before it asks for the next one, and
  does not count it.
- **The same month in two runs** is how vetflow keeps the one that failed, next to the one
  that succeeded. Airflow runs the same one again.

Measured on 2027-01-01 on the same machine, with Airflow 3.4.1 and the vetflow that follows
0.8.1. They are the medians of four rounds of vetflow, which took from 9.2 to 10.3 s in the
first row, and three of Airflow.

## What they do not say

A task that takes a minute takes a minute in all of them. These numbers matter when a flow
has many short tasks, or when someone waits for it.

[Next to other tools](../docs/comparison.md) compares what each one can do.

The numbers say nothing about many machines working together, which is what the servers of Airflow
and Temporal are made for. The time of a disk write also changes from one machine to
another and from one hour to the next, so compare numbers of the same round only.
