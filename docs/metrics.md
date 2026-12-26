# Metrics for Prometheus

A daemon that runs for weeks is easier to watch from the place where the rest of
the machines are watched. It can serve metrics that Prometheus reads, which is off
unless asked for.

```python
vf.serve([report, cleanup], metrics=9464)
```

```rust
Daemon::new(engine).flow(report, [nightly]).metrics("127.0.0.1:9464".parse()?)
```

```sh
vetflow serve flows/ --metrics 9464
```

They are at `http://127.0.0.1:9464/metrics`. A port alone is only reached from the
same machine. When Prometheus is on another one, give an address such as
`0.0.0.0:9464`, and mind that anyone who reaches it can read the metrics, since
there is no password. They have the names of projects, flows, tasks and pools,
and never params, outputs, reasons or run ids.

```yaml
scrape_configs:
  - job_name: vetflow
    static_configs:
      - targets: ["localhost:9464"]
```

## What there is

| Metric | Labels | What it says |
| --- | --- | --- |
| `vetflow_runs_started_total` | `project`, `flow` | runs that began |
| `vetflow_runs_ended_total` | and `state` | runs that ended as `succeeded`, `failed` or `cancelled` |
| `vetflow_task_attempts_total` | and `task`, `result` | attempts that ended as `succeeded`, `failed`, `retried` or `cancelled` |
| `vetflow_task_duration_seconds` | `project`, `flow`, `task` | a histogram of how long the attempts took, without their verifiers |
| `vetflow_tasks_running` | `project`, `flow` | attempts running right now |
| `vetflow_pool_waiting_runs` | `pool` | runs that wait for their turn in a [pool](tasks.md#limits-shared-between-runs) |
| `vetflow_next_run_timestamp_seconds` | `project`, `flow` | when its next schedule comes due |

The counts begin at zero when the daemon starts, as Prometheus expects, and only
have the flows that this daemon serves. A run of one of them that another process
executes in the same store counts too. The instances of a mapped task count
together under its name, so a long list does not make thousands of series.
[`vetflow stats`](cli.md#how-a-flow-does-over-time) is the way to look at the
runs from before.

## Alerts and a dashboard

Two alerts cover most of it, a run that failed and a daemon that is gone.

```yaml
groups:
  - name: vetflow
    rules:
      - alert: VetflowRunFailed
        expr: increase(vetflow_runs_ended_total{state="failed"}[15m]) > 0
      - alert: VetflowDaemonDown
        expr: up{job="vetflow"} == 0
        for: 5m
```

A [hook](hooks.md) tells about a failure too, without Prometheus, and it knows
which run it was.

[This Grafana dashboard](grafana.json) shows the runs that ended, the attempts
that failed, the time each task takes and when each flow runs next. Download it
and import it in Grafana, and choose there which Prometheus it reads from.
