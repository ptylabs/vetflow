# Traces for OpenTelemetry

Each run can also be a trace in the place where the rest of a system is watched, such
as Grafana Tempo, Jaeger, Datadog or Honeycomb. The run is one span with a span
inside for each attempt of each task, and nothing is sent unless the usual variable
of OpenTelemetry says where.

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
uv run python flows.py
```

A trace goes out once its run has ended, whichever way it was started, and whoever
waits for the run waits for that too. When the collector does not answer, the run
ends as it would have and the problem is only logged. The run is still in the store,
so it can be sent later.

```sh
vetflow export 01MAR2PB
```

The same command sends a run from before the variable was set, or one that waits or
has not ended, with what has happened so far. The ids of a trace come from its run,
so sending it again does not make another one. That is also what happens when a task
is [retried by hand](cli.md) after its run ended.

## What there is

| Span | Its name | What it says |
| --- | --- | --- |
| The run | the flow | `vetflow.run.id`, `vetflow.project`, `vetflow.flow`, `vetflow.run.state`, and `vetflow.replay_of` in a [replay](replay.md) |
| An attempt of a task | the task | `vetflow.task`, `vetflow.attempt`, `vetflow.attempt.state` and `vetflow.cached` |
| A verdict, inside its attempt | the [verifier](verification.md) | `vetflow.task` and `vetflow.verdict.passed` |
| A [step](steps.md), inside its attempt | the step, such as `judge/ask` | `vetflow.task`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens` and `vetflow.cost` |

A run or an attempt that failed, a rejected verdict and a call that failed have the
status of an error. The instances of a mapped task share the name of the task, and
`vetflow.task` tells them apart. A task that was skipped has no span.

## What is never sent

A trace has names, ids, states, times, tokens and costs. Params, outputs, logs, what
a step asked or got, feedback and the reasons of a failure stay in the store, since
they can hold data, and `vetflow show` has them. Names do go out, and the
[key of a mapped instance](tasks.md) is part of its name, so do not take it from
something private.

## Settings

These are the standard variables, so a machine that already sends its traces
somewhere needs nothing else.

| Variable | What it does |
| --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | The address of the collector, to which `/v1/traces` is added |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | The whole address, when traces go somewhere else |
| `OTEL_EXPORTER_OTLP_HEADERS` | What the service asks for, such as `x-api-key=...` |
| `OTEL_EXPORTER_OTLP_TIMEOUT` | How many milliseconds the collector may take, 10,000 unless set |
| `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES` | How this program is called, `vetflow` unless set, and what else describes it |
| `OTEL_SDK_DISABLED=true`, `OTEL_TRACES_EXPORTER=none` | Send nothing |

Traces go over HTTP as JSON, which collectors take on port 4318. Port 4317 is for gRPC
and does not work. A program in Rust needs the `telemetry` feature of the crate, while
the Python package and the `vetflow` command have it already.

For the counts and times of many runs together there are the
[metrics for Prometheus](metrics.md), which an OpenTelemetry collector reads too.
