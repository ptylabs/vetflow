# Rust quick start

The engine is a Rust crate, and Rust programs use it directly. Tasks are async
closures, and values pass between them as JSON.

## Install

```sh
cargo add vetflow serde_json
cargo add tokio --features macros,rt-multi-thread,time
```

## A first flow

```rust
use std::time::Duration;

use serde_json::json;
use vetflow::{Engine, Flow, Task, default_store};

#[tokio::main]
async fn main() -> Result<(), vetflow::Error> {
    let flow = Flow::new("weather")
        .task(
            Task::new("fetch", |_| async {
                println!("fetching...");
                tokio::time::sleep(Duration::from_secs(2)).await; // a slow API
                Ok(json!([12.5, 14.0, 9.5, 11.0]))
            })
            .cache(true),
        )
        .task(
            Task::new("average", |ctx| async move {
                let temps: Vec<f64> = ctx.input("fetch")?;
                Ok(json!(temps.iter().sum::<f64>() / temps.len() as f64))
            })
            .after(["fetch"])
            .retries(2),
        );

    let report = Engine::new(default_store()?).run(&flow, json!({})).await?;
    println!("{} {} {}", report.run_id, report.state, report.outputs["average"]);
    Ok(())
}
```

`after` declares the dependencies, and `ctx.input` reads the output of one of
them as any type that implements `Deserialize`. A task returns a JSON value,
or an error that fails the attempt. Any error type converts with `?`, and
`TaskError::msg` builds one from a message.

Run it twice with `cargo run`. The second run does not print `fetching`,
because `fetch` is cached. Rust closures cannot be hashed, so when the body of
a cached task changes, give it a new `.version("2")` and the old outputs stop
being reused.

## Resume, inspect and control

`Engine::resume(&flow, run_id)` continues a run that stopped halfway, and the
`vetflow` command (`cargo install vetflow-cli`, or `pip install vetflow`) lists, shows, pauses, cancels
and retries runs, as in the [Python quick start](quickstart-python.md#look-at-what-happened).

For flows that run on a schedule, the `Daemon` type runs cron schedules and
picks up runs whose process died. See
[Schedules and the daemon](scheduler.md) for an example, and
[Tasks and flows](tasks.md) for `ctx.blocking` and the other task
options. The API reference is on [docs.rs](https://docs.rs/vetflow).
