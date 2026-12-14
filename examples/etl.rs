//! A small ETL flow: extract, two parallel transforms, then load.
//!
//! cargo run -p vetflow-core --example etl [store.db]
//!
//! Without a store it uses the default one, which `vetflow runs` reads.
//! Run it twice: the cached `extract` is not executed the second time.

use std::path::PathBuf;
use std::time::Duration;

use serde_json::json;
use vetflow_core::{Engine, Flow, Task, TaskError, default_store};

#[tokio::main]
async fn main() -> Result<(), vetflow_core::Error> {
    let store = match std::env::args_os().nth(1) {
        Some(path) => PathBuf::from(path),
        None => default_store()?,
    };

    let flow = Flow::new("etl")
        .max_parallel(2)
        .task(
            Task::new("extract", |_| async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                Ok(json!([4, 8, 15, 16, 23, 42]))
            })
            .cache(true),
        )
        .task(
            Task::new("sum", |ctx| async move {
                let rows: Vec<i64> = ctx.input("extract")?;
                Ok(json!(rows.iter().sum::<i64>()))
            })
            .after(["extract"]),
        )
        .task(
            // Fails on its first attempt to show retries in the history.
            Task::new("max", |ctx| async move {
                if ctx.attempt == 1 {
                    return Err(TaskError::msg("flaky source"));
                }
                let rows: Vec<i64> = ctx.input("extract")?;
                Ok(json!(rows.into_iter().max()))
            })
            .after(["extract"])
            .retries(2),
        )
        .task(
            Task::new("load", |ctx| async move {
                let sum: i64 = ctx.input("sum")?;
                let max: i64 = ctx.input("max")?;
                Ok(json!({ "sum": sum, "max": max }))
            })
            .after(["sum", "max"]),
        );

    let report = Engine::new(&store).run(&flow, json!({})).await?;
    println!("run {} {}", report.run_id, report.state);
    for (task, state) in &report.tasks {
        println!("  {task:<8} {state}");
    }
    println!("load -> {}", report.outputs["load"]);
    Ok(())
}
