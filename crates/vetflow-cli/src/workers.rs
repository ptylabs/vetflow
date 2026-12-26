//! `vetflow workers`: the machines that run tasks for a daemon.

use vetflow_core::{Store, WorkerEntry};

use crate::{Result, control, output};

pub fn list(store: &Store, json: bool) -> Result {
    let workers = store.workers()?;
    if json {
        println!("{}", serde_json::to_string_pretty(&workers)?);
        return Ok(());
    }
    if workers.is_empty() {
        println!("no worker has connected to a daemon of this store");
        return Ok(());
    }
    let rows: Vec<Vec<String>> = workers
        .iter()
        .map(|worker| {
            vec![
                worker.name.clone(),
                state(worker).into(),
                format!("{}/{}", worker.running.len(), worker.slots),
                worker.takes.join(", "),
                worker.address.clone(),
                output::time(worker.seen_at),
                worker.running.join(", "),
            ]
        })
        .collect();
    let headers = [
        "WORKER", "STATE", "SLOTS", "TAKES", "DAEMON", "SEEN", "RUNNING",
    ];
    print!("{}", output::table(&headers, &rows));
    Ok(())
}

/// One that is `retired` can be turned off, and one that is `retiring` has work left.
fn state(worker: &WorkerEntry) -> &'static str {
    let busy = worker.running.len();
    match worker {
        WorkerEntry { retired: true, .. } if busy > 0 => "retiring",
        WorkerEntry { retired: true, .. } => "retired",
        WorkerEntry { slots: 0, .. } => "gone",
        WorkerEntry { slots, .. } if busy >= *slots as usize => "busy",
        _ => "free",
    }
}

pub fn retire(store: &Store, name: &str, json: bool) -> Result {
    let workers = store.workers()?;
    let Some(worker) = workers.iter().find(|worker| worker.name == name) else {
        let mut known: Vec<&str> = workers.iter().map(|worker| &*worker.name).collect();
        known.dedup();
        return Err(match known.is_empty() {
            true => format!("no worker called `{name}` has connected"),
            false => format!(
                "no worker called `{name}` has connected, there is {}",
                known.join(", ")
            ),
        }
        .into());
    };
    let now = store.retire_worker(name, &control::actor())?;
    if json {
        let out = serde_json::json!({
            "worker": name, "retired_now": now, "running": worker.running,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else if worker.running.is_empty() {
        println!("{name} gets no more tasks and has none, so it can be turned off");
    } else {
        println!(
            "{name} gets no more tasks and still has {}",
            worker.running.join(", ")
        );
    }
    Ok(())
}

pub fn give_back(store: &Store, name: &str, json: bool) -> Result {
    let now = store.return_worker(name)?;
    if json {
        let out = serde_json::json!({ "worker": name, "returned_now": now });
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else if now {
        println!("{name} gets tasks again");
    } else {
        println!("{name} was not retired");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_state_says_whether_a_worker_can_take_more_and_be_turned_off() {
        let state = |retired, running, slots| {
            let running = vec!["run/task".to_owned(); running];
            let worker = serde_json::json!({
                "name": "ann", "address": "127.0.0.1:8402", "takes": ["gpu"], "slots": slots,
                "running": running, "seen_at": 0, "retired": retired,
            });
            state(&serde_json::from_value(worker).unwrap())
        };
        assert_eq!(state(false, 0, 2), "free");
        assert_eq!(state(false, 1, 2), "free");
        assert_eq!(state(false, 2, 2), "busy");
        assert_eq!(state(false, 0, 0), "gone");
        assert_eq!(state(true, 1, 2), "retiring");
        assert_eq!(state(true, 0, 2), "retired");
        assert_eq!(state(true, 0, 0), "retired");
    }
}
