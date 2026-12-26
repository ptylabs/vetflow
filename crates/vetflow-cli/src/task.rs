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
        // A waiting one is there for the person who has to approve it.
        let has_output = matches!(row.state.as_str(), "done" | "verified" | "waiting");
        let output = match history.iter().rev().find_map(|e| e.output.as_deref()) {
            Some(hash) if content == Content::Readable && has_output => {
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
        let mut out = format!("{}/{}  {}\n\n", self.run, self.task.task, self.summary());
        for note in self.notes() {
            out += &format!("{note}\n\n");
        }
        for (place, (title, shown)) in self.sections()?.into_iter().enumerate() {
            if place > 0 {
                out += &format!("\n{title}\n");
            }
            match shown {
                Shown::Table(headers, rows) => out += &output::table(&headers, &rows),
                Shown::Json(value) => out += &format!("{value}\n"),
            }
        }
        Ok(out)
    }

    /// Its state and how long it took.
    pub fn summary(&self) -> String {
        let row = &self.task;
        format!(
            "{}  attempt {}  took {}  total {}",
            row.state,
            row.attempt,
            output::or_dash(row.attempt_ms.map(output::duration)),
            output::or_dash(row.duration_ms.map(output::duration)),
        )
    }

    /// Its labels, and why its content cannot be read when it cannot.
    pub fn notes(&self) -> Vec<String> {
        let labels = &self.task.labels;
        let labelled = (!labels.is_empty()).then(|| format!("labelled {}", labels.join(", ")));
        labelled
            .into_iter()
            .chain(unreadable(&self.content))
            .collect()
    }

    /// Everything else, each with its title and starting with the history.
    pub fn sections(self) -> Result<Vec<(&'static str, Shown)>> {
        let rows = self.history.into_iter().map(|e| {
            vec![
                output::time(e.at),
                e.attempt.to_string(),
                e.state,
                e.actor,
                e.reason.unwrap_or_default(),
            ]
        });
        let headers = vec!["AT", "ATTEMPT", "STATE", "ACTOR", "REASON"];
        let mut sections = vec![("history", Shown::Table(headers, rows.collect()))];
        if !self.steps.is_empty() {
            sections.push(("steps", steps_table(self.steps)));
        }
        if !self.verdicts.is_empty() {
            let rows = self.verdicts.into_iter().map(|v| {
                vec![
                    output::time(v.at),
                    v.attempt.to_string(),
                    v.verifier,
                    if v.passed { "passed" } else { "rejected" }.to_string(),
                    v.feedback.unwrap_or_default(),
                ]
            });
            let headers = vec!["AT", "ATTEMPT", "VERIFIER", "VERDICT", "FEEDBACK"];
            sections.push(("verdicts", Shown::Table(headers, rows.collect())));
        }
        for (title, value) in [("spawned with", self.input), ("output", self.output)] {
            if let Some(value) = value {
                sections.push((title, Shown::Json(serde_json::to_string_pretty(&value)?)));
            }
        }
        Ok(sections)
    }
}

pub enum Shown {
    /// The headers and the rows.
    Table(Vec<&'static str>, Vec<Vec<String>>),
    Json(String),
}

/// The calls a task made, with what they used when any step recorded it.
fn steps_table(steps: Vec<StepEntry>) -> Shown {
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
    Shown::Table(headers, rows)
}
