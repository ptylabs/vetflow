# vetflow

Durable, verifiable task orchestration for Rust and Python, with no server.

Declare a flow of tasks, run it, and every state change goes to one SQLite
file. Finished work is cached, a run that stops halfway resumes where it
stopped, and the `vetflow` command (crate `vetflow-cli`) inspects, pauses,
cancels and retries runs from any process.

```rust
use vetflow::{Engine, Flow, Task, default_store};
use serde_json::json;

let flow = Flow::new("etl")
    .task(Task::new("extract", |_| async { Ok(json!([1, 2, 3])) }).cache(true))
    .task(Task::new("sum", |ctx| async move {
        let rows: Vec<i64> = ctx.input("extract")?;
        Ok(json!(rows.iter().sum::<i64>()))
    }).after(["extract"]));

let report = Engine::new(default_store()?).run(&flow, json!({})).await?;
```

vetflow is at an early stage and its API and store format still change
between versions. See the [repository](https://github.com/ptylabs/vetflow)
for the documentation and the roadmap.
