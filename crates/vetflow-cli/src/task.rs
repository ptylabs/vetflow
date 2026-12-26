//! `vetflow task`, everything the store has about one task of a run.

use serde::Serialize;
use serde_json::Value;
use vetflow_core::{Content, HistoryEntry, StepEntry, Store, VerdictEntry};

use crate::view::{self, TaskRow};
use crate::{Result, now_ms, output, run_and_task, unreadable};

pub fn task(store: &Store, target: &str, json: bool) -> Result {
    let (run, name) = run_and_task(target)?;
    let detail = TaskDetail::read(store, &store.resolve_run(run)?, name)?;
    if json {
        println!("{}", serde_json::to_string_pretty(&detail)?);
    } else {
        print!("{}", detail.text()?);
    }
    Ok(())
}

#[derive(Serialize)]
pub struct TaskDetail {
    run: String,
    task: TaskRow,
    history: Vec<HistoryEntry>,
    steps: Vec<StepEntry>,
    verdicts: Vec<VerdictEntry>,
    /// What a spawned task was given.
    input: Option<Value>,
    output: Option<Value>,
    content: Content,
}

impl TaskDetail {
    pub fn read(store: &Store, run_id: &str, name: &str) -> Result<TaskDetail> {
        let history: Vec<_> = store
            .history(run_id)?
            .into_iter()
            .filter(|e| e.task.as_deref() == Some(name))
            .collect();
        let row = view::tasks(&history, now_ms())
            .pop()
            .ok_or_else(|| format!("run {run_id} has no task `{name}`"))?;
        let content = store.content(run_id)?;
        // Only what a task spawned is pending with content, the input it was given.
        let input = match history.iter().find(|e| e.state == "pending") {
            Some(HistoryEntry {
                output: Some(hash), ..
            }) if content == Content::Readable => Some(store.get_blob(run_id, hash)?),
            _ => None,
        };
        let succeeded = row.state == "done" || row.state == "verified";
        let output = match history.iter().rev().find_map(|e| e.output.as_deref()) {
            Some(hash) if content == Content::Readable && succeeded => {
                Some(store.get_blob(run_id, hash)?)
            }
            _ => None,
        };
        let verdicts = store
            .verdicts(run_id)?
            .into_iter()
            .filter(|v| v.task == name)
            .collect();
        Ok(TaskDetail {
            run: run_id.to_owned(),
            task: row,
            history,
            steps: store.steps(run_id, name)?,
            verdicts,
            input,
            output,
            content,
        })
    }

    pub fn text(self) -> Result<String> {
        let row = self.task;
        let mut out = format!(
            "{}/{}  {}  attempt {}  took {}  total {}\n\n",
            self.run,
            row.task,
            row.state,
            row.attempt,
            output::or_dash(row.attempt_ms.map(output::duration)),
            output::or_dash(row.duration_ms.map(output::duration)),
        );
        if !row.labels.is_empty() {
            out += &format!("labelled {}\n\n", row.labels.join(", "));
        }
        if let Some(why) = unreadable(&self.content) {
            out += &format!("{why}\n\n");
        }
        let rows: Vec<Vec<String>> = self
            .history
            .into_iter()
            .map(|e| {
                vec![
                    output::time(e.at),
                    e.attempt.to_string(),
                    e.state,
                    e.actor,
                    e.reason.unwrap_or_default(),
                ]
            })
            .collect();
        out += &output::table(&["AT", "ATTEMPT", "STATE", "ACTOR", "REASON"], &rows);
        if !self.steps.is_empty() {
            out += &format!("\nsteps\n{}", steps_table(self.steps));
        }
        if !self.verdicts.is_empty() {
            let rows: Vec<Vec<String>> = self
                .verdicts
                .into_iter()
                .map(|v| {
                    vec![
                        output::time(v.at),
                        v.attempt.to_string(),
                        v.verifier,
                        if v.passed { "passed" } else { "rejected" }.to_string(),
                        v.feedback.unwrap_or_default(),
                    ]
                })
                .collect();
            let headers = ["AT", "ATTEMPT", "VERIFIER", "VERDICT", "FEEDBACK"];
            out += &format!("\nverdicts\n{}", output::table(&headers, &rows));
        }
        if let Some(value) = self.input {
            let value = serde_json::to_string_pretty(&value)?;
            out += &format!("\nspawned with\n{value}\n");
        }
        if let Some(value) = self.output {
            let value = serde_json::to_string_pretty(&value)?;
            out += &format!("\noutput\n{value}\n");
        }
        Ok(out)
    }
}

/// The calls a task made, with what they used when any step recorded it.
fn steps_table(steps: Vec<StepEntry>) -> String {
    let any_usage = steps.iter().any(|s| s.usage.is_some());
    let mut headers = vec!["AT", "ATTEMPT", "STEP", "TOOK"];
    if any_usage {
        headers.extend(["TOKENS", "COST"]);
    }
    headers.push("RESULT");
    let rows: Vec<Vec<String>> = steps
        .into_iter()
        .map(|s| {
            let mut row = vec![
                output::time(s.started_at),
                s.attempt.to_string(),
                s.step,
                output::duration(s.took_ms),
            ];
            if any_usage {
                row.push(output::or_dash(
                    s.usage.map(|u| view::tokens(&u).to_string()),
                ));
                row.push(output::or_dash(
                    s.usage.and_then(|u| u.cost).map(output::cost),
                ));
            }
            row.push(match (s.failed, s.error) {
                (false, _) => "stored".to_owned(),
                (true, Some(error)) => format!("failed, {error}"),
                (true, None) => "failed".to_owned(),
            });
            row
        })
        .collect();
    output::table(&headers, &rows)
}
