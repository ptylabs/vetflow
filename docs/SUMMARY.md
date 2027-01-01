<!-- markdownlint-disable-file MD025 -->
# Summary

[Introduction](README.md)

# Getting started

- [A hundred summaries](demo.md)
- [Installation](install.md)
- [Python](quickstart-python.md)
- [Rust](quickstart-rust.md)
- [Rust or Python](rust-or-python.md)
- [Coming from Airflow](from-airflow.md)

# Building blocks

- [Tasks and flows](tasks.md)
- [Failures and retries](failures.md)
- [Tasks that run only sometimes](conditions.md)
- [Checking outputs](verification.md)
- [The cache](cache.md)
- [Crashes and resume](durability.md)
- [Calls that are not repeated](steps.md)
- [Seeing the calls before they are made](preview.md)
- [Limiting what a run spends](budgets.md)
- [Running a run again without its calls](replay.md)
- [Trying a change on earlier runs](trial.md)
- [Projects and the store](store.md)
- [Tasks in other languages](programs.md)
- [Secrets](secrets.md)
- [Where data may go](labels.md)
- [Schedules and the daemon](scheduler.md)
- [Hearing about a run that ended, waits or is late](hooks.md)
- [Metrics for Prometheus](metrics.md)
- [Traces for OpenTelemetry](traces.md)
- [Flows of commands](manifests.md)
- [The supervisor](supervisor.md)
- [Watching and steering runs](cli.md)
- [The output of --json](json.md)
- [From another machine](remote.md)
- [Taking a run to your machine](pull.md)
- [Tasks on another machine](workers.md)

# Building an ETL

- [Overview](etl/README.md)
- [Shaping the flow](etl/shape.md)
- [Extract](etl/extract.md)
- [Large files](etl/large-files.md)
- [Load](etl/load.md)
- [Running on a schedule](etl/schedule.md)
- [Operating it](etl/operate.md)
- [Language model steps](etl/llm.md)
- [A complete example](etl/example.md)

# Design and roadmap

- [Overview](design/README.md)
- [Architecture](architecture.md)
- [Security](security.md)
- [Agents and budgets](design/agents.md)
- [Runners](design/runners.md)
- [The protocol of programs](protocol.md)
- [The format of the store](store-format.md)
- [Operations](design/operations.md)

# Project

- [Next to other tools](comparison.md)
- [What a version promises](stability.md)
- [Releasing](releasing.md)
