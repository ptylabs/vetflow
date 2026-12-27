# Next to other tools

vetflow is not the right choice for everybody. This page says what each tool gives you
and what it asks of you, so you can choose. It was checked against their documentation on
2026-12-27, and they change often. If something here is wrong or out of date, tell us in
an [issue](https://github.com/ptylabs/vetflow/issues).

How fast each one is and what it uses is measured in the
[benchmarks](https://github.com/ptylabs/vetflow/tree/main/benchmarks).

## What you have to run

| | Processes | Where the state lives | Languages of your tasks |
| --- | --- | --- | --- |
| vetflow | Yours | A SQLite file, or Postgres | Python, Rust, and any program |
| DBOS | Yours | Postgres, or SQLite while you develop | Python, TypeScript, Go, Java, Rust |
| Temporal | A server, and your workers | Postgres, MySQL or Cassandra | Go, Java, Python, TypeScript, .NET, Ruby, PHP, Rust |
| Prefect | A server, or a temporary one that it starts, and yours | Postgres, or SQLite on one server | Python |
| Dagster | Yours, with a web server and a daemon for schedules | Postgres or SQLite | Python, and others through Pipes |
| Airflow | A scheduler, a DAG processor and an API server | Postgres or MySQL | Python |

All of them can be hosted by a company except vetflow, which only runs where you put it.

## What happens when something goes wrong

| | After a crash | Reuses results of earlier runs |
| --- | --- | --- |
| vetflow | Goes on after the last finished task or step | Yes, when code and inputs are the same |
| DBOS | Goes on after the last finished step | No |
| Temporal | Goes on after the last finished activity | No |
| Prefect | Marks the run as crashed if you turn that on, and a new try can reuse saved results | Yes, by the policy you choose |
| Dagster | Restarts it if you turn that on, or runs again from the failure | Yes, for assets with a code version |
| Airflow | Tries again the task that was lost | No |

DBOS and Temporal do not start a workflow twice with the same identifier, which is another
way to avoid repeated work.

## Whether a result can be trusted

| | Checks a result before others use it | Waits for a person | Limits tokens and cost |
| --- | --- | --- | --- |
| vetflow | Yes, with a schema, your code, a model or a person, and can ask for a repair | Yes | Yes, for a task or a run |
| DBOS | In your code | Yes, with a message | In your code |
| Temporal | In your code | Yes, with a signal | In your code |
| Prefect | In your code | Yes, it pauses the run | In your code |
| Dagster | Yes, with asset checks that block | In your code | In your code |
| Airflow | With a task of its own, such as those that check SQL | Yes, with an operator | In your code |

## Who can read it, and who can change it

| | Encrypts inputs and results | Detects a changed history |
| --- | --- | --- |
| vetflow | Yes, from the start, with a key for each run | Yes, with a chain of hashes and signatures |
| DBOS | With a serializer that you write | Not documented |
| Temporal | With a codec that you write | Not documented |
| Prefect | With a serializer that you write | Not documented |
| Dagster | With an I/O manager that you write | Not documented |
| Airflow | Only connections and variables | Not documented |

## When to choose another one

- **You want to connect to many services without writing code.** Airflow has packages for
  about a hundred, and Dagster and Prefect for dozens. vetflow has none, and you call the
  library of each service from your task.
- **Your work needs many machines.** The others were built for it. In vetflow one machine
  decides, and lending tasks to others is still [experimental](workers.md).
- **Several teams share one installation.** vetflow has [roles](remote.md) for a few
  people and machines, but no teams and no single sign-on.
- **You need years of use in production behind it.** vetflow started in December 2026 and
  its interface [may still change](stability.md).
- **You think in tables and not in tasks.** Dagster follows each table, where it came
  from and whether it is up to date.

## When vetflow fits

- You want durable runs from a script, a small server or an application, without
  installing anything else.
- Your tasks are slow, expensive or can be wrong, as those that call a model, and what
  they return has to be checked before it is used.
- The data should not leave your machine, or somebody will ask you to prove what happened.

## Where this comes from

- DBOS, on its [architecture](https://docs.dbos.dev/architecture),
  [configuration](https://docs.dbos.dev/python/reference/configuration) and
  [messages](https://docs.dbos.dev/python/tutorials/workflow-communication).
- Temporal, on its [languages](https://docs.temporal.io/encyclopedia/temporal-sdks),
  [databases](https://docs.temporal.io/temporal-service/persistence) and
  [codecs](https://docs.temporal.io/payload-codec).
- Prefect, on its [server](https://docs.prefect.io/v3/concepts/server),
  [cache](https://docs.prefect.io/v3/concepts/caching),
  [pauses](https://docs.prefect.io/v3/advanced/interactive) and
  [crashed runs](https://docs.prefect.io/v3/advanced/detect-zombie-flows).
- Dagster, on its [services](https://docs.dagster.io/deployment/oss/oss-deployment-architecture),
  [asset checks](https://docs.dagster.io/guides/test/asset-checks),
  [versions](https://docs.dagster.io/guides/build/assets/asset-versioning-and-caching) and
  [crashed runs](https://docs.dagster.io/deployment/execution/run-monitoring).
- Airflow, on its [components](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html),
  [database](https://airflow.apache.org/docs/apache-airflow/stable/howto/set-up-database.html),
  [lost tasks](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html),
  [approvals](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/hitl.html) and
  [encryption](https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/fernet.html).
