//! Trying the code of a task, as it is now, against earlier runs of its flow. Each
//! one is replayed from that task with new calls, and what came out is put next to
//! what there was.

use std::collections::VecDeque;
use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;
use tokio::task::JoinSet;

use crate::budget::{Account, Spent};
use crate::replay::belongs_to_task;
use crate::{Budget, Engine, Error, Flow, Replay, Store, TaskState};

/// Which task to try, and on what.
///
/// ```
/// # use vetflow_core::{Budget, Trial};
/// let trial = Trial::of("summary").last(50).budget(Budget::new().cost(2.0));
/// ```
#[derive(Debug, Clone)]
pub struct Trial {
    task: String,
    runs: Vec<String>,
    last: usize,
    fresh: bool,
    with_the_rest: bool,
    budget: Option<Budget>,
    parallel: usize,
}

impl Trial {
    /// Tries `task`, one that the flow itself declares, on the last 20 runs that got to
    /// run it.
    pub fn of(task: impl Into<String>) -> Self {
        Self {
            task: task.into(),
            runs: Vec::new(),
            last: 20,
            fresh: false,
            with_the_rest: false,
            budget: None,
            parallel: 4,
        }
    }

    /// Takes the newest `runs` that ended and got to run the task, whether it went well
    /// or not.
    pub fn last(mut self, runs: usize) -> Self {
        self.last = runs;
        self
    }

    /// Takes the runs with these ids in place of the last ones.
    pub fn runs(mut self, ids: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.runs = ids.into_iter().map(Into::into).collect();
        self
    }

    /// Makes every call again. Without it, a call whose request is the same as before
    /// takes the answer it got then. Trying code that has not changed like this shows
    /// what changes only by chance.
    pub fn fresh(mut self) -> Self {
        self.fresh = true;
        self
    }

    /// Runs the tasks that come after it too, with whatever they write or send.
    pub fn with_the_rest(mut self) -> Self {
        self.with_the_rest = true;
        self
    }

    /// What all the runs of the trial may use together.
    pub fn budget(mut self, budget: Budget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// How many runs execute at the same time, four by default.
    pub fn parallel(mut self, runs: usize) -> Self {
        self.parallel = runs.max(1);
        self
    }
}

/// What came out of a [`Trial`].
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct TrialReport {
    /// The newest run first.
    pub tried: Vec<Tried>,
    /// Why it ended before all of them, when its budget was used up.
    pub stopped: Option<String>,
}

/// An earlier run, with how the task went in it and how it goes now.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct Tried {
    pub run: String,
    pub before: Side,
    /// The new run and how the task went in it. `None` when it was not tried.
    pub now: Option<(String, Side)>,
}

/// How the task went in one run.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct Side {
    /// Whether it ended well. One that waited for a person counts as such when its
    /// verifiers had accepted the output.
    pub accepted: bool,
    /// How many outputs were rejected on the way.
    pub rejections: usize,
    pub output: Option<Value>,
    /// Why it failed, when it did.
    pub reason: Option<String>,
    /// What its calls used, those of its verifiers included.
    pub used: Spent,
}

/// What an execution has to know of the trial that it is part of.
pub(crate) struct Trying {
    /// The position of the task in the flow.
    pub task: usize,
    pub fresh: bool,
    pub with_the_rest: bool,
    pub account: Option<Arc<Account>>,
}

impl Engine {
    /// The runs that `trial` would take and how the task went in each, without running
    /// anything. What they used is the best guess of what the trial will.
    pub fn look_at_trial(&self, flow: &Flow, trial: &Trial) -> Result<TrialReport, Error> {
        self.position_of(flow, trial)?;
        let store = Store::open(&self.store_path)?;
        let runs = match trial.runs.is_empty() {
            true => store.last_that_ran(flow, &trial.task, trial.last)?,
            false => trial.runs.clone(),
        };
        let tried = runs.into_iter().map(|run| {
            store.may_be_tried(flow, &run, &trial.task)?;
            let before = store.side(&run, &trial.task)?;
            Ok(Tried {
                run,
                before,
                now: None,
            })
        });
        Ok(TrialReport {
            tried: tried.collect::<Result<_, Error>>()?,
            stopped: None,
        })
    }

    /// Runs the task of `trial` again, with the code it has now, in each of its runs.
    /// The tasks before it keep what they returned, and those after it do not run. The
    /// earlier runs do not change, and the new ones are replays, which no schedule,
    /// statistic or cache counts.
    ///
    /// Limit: nobody is asked to approve anything in a trial, so an output that its
    /// verifiers accept and that waits for a person counts as accepted.
    pub async fn trial(&self, flow: &Flow, trial: &Trial) -> Result<TrialReport, Error> {
        let task = self.position_of(flow, trial)?;
        let mut report = self.look_at_trial(flow, trial)?;
        let account = trial
            .budget
            .map(|limits| Account::new("the trial".into(), limits, Spent::default()));
        let trying = Arc::new(Trying {
            task,
            fresh: trial.fresh,
            with_the_rest: trial.with_the_rest,
            account: account.clone(),
        });
        let flow = Arc::new(flow.clone());
        let mut left: VecDeque<usize> = (0..report.tried.len()).collect();
        let mut running = JoinSet::new();
        while !left.is_empty() || !running.is_empty() {
            while running.len() < trial.parallel
                && report.stopped.is_none()
                && let Some(i) = left.pop_front()
            {
                let (engine, flow) = (self.clone(), Arc::clone(&flow));
                let (trying, task) = (Arc::clone(&trying), trial.task.clone());
                let run = report.tried[i].run.clone();
                running.spawn(async move {
                    let how = Replay::new().from(task.as_str()).live();
                    let ended = engine.try_run(&flow, &run, &how, trying).await?;
                    let side = Store::open(&engine.store_path)?.side(&ended, &task)?;
                    Ok::<_, Error>((i, ended, side))
                });
            }
            let Some(joined) = running.join_next().await else {
                break;
            };
            let (i, run, side) = match joined {
                Ok(ended) => ended?,
                Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
                Err(_) => continue,
            };
            let refused = account.as_ref().and_then(|account| account.refused());
            // It may have failed only because there was nothing left to spend.
            if side.accepted || refused.is_none() {
                report.tried[i].now = Some((run, side));
            }
            report.stopped = refused;
        }
        Ok(report)
    }

    fn position_of(&self, flow: &Flow, trial: &Trial) -> Result<usize, Error> {
        flow.check()?;
        if let Some(why) = trial.budget.and_then(|budget| budget.unfit()) {
            return Err(Error::InvalidFlow(format!("the trial has {why}")));
        }
        crate::engine::starts_at(flow, &trial.task)
    }
}

impl Store {
    /// The newest runs of `flow` that ended and got to run `task`, `last` at most.
    fn last_that_ran(&self, flow: &Flow, task: &str, last: usize) -> Result<Vec<String>, Error> {
        let runs = self.own_runs(flow.project(), flow.name())?;
        let mut found = Vec::new();
        for (run, state) in runs.into_iter().rev() {
            if found.len() == last {
                break;
            }
            if state.is_terminal() && self.got_to_run(&run, task)? && self.has_content(&run)? {
                found.push(run);
            }
        }
        Ok(found)
    }

    fn got_to_run(&self, run: &str, task: &str) -> Result<bool, Error> {
        let states = self.task_states(run)?;
        let state = states.iter().find(|t| t.task == task).map(|t| t.state);
        Ok(matches!(
            state,
            Some(TaskState::Done | TaskState::Verified | TaskState::Failed)
        ))
    }

    /// Whether the run was not shredded.
    fn has_content(&self, run: &str) -> Result<bool, Error> {
        match self.params(run) {
            Ok(_) => Ok(true),
            Err(Error::RunKeyGone(_)) => Ok(false),
            Err(err) => Err(err),
        }
    }

    fn may_be_tried(&self, flow: &Flow, run: &str, task: &str) -> Result<(), Error> {
        crate::engine::belongs_to(self, run, flow)?;
        if !self
            .run_state(run)?
            .is_some_and(|state| state.is_terminal())
        {
            return Err(Error::RunNotFinished(run.into()));
        }
        if !self.got_to_run(run, task)? {
            return Err(Error::InvalidFlow(format!(
                "run {run} did not run `{task}`"
            )));
        }
        Ok(())
    }

    /// How `task` went in a run, with its instances or the tasks inside it.
    fn side(&self, run: &str, task: &str) -> Result<Side, Error> {
        let history = self.history(run)?;
        let entries = history.iter().filter(|e| e.task.as_deref() == Some(task));
        let last = entries
            .clone()
            .next_back()
            .ok_or_else(|| Error::Corrupt(format!("run {run} has no task {task}")))?;
        let verdicts = self.verdicts(run)?;
        let mut rejected = verdicts
            .iter()
            .filter(|v| !v.passed && belongs_to_task(&v.task, task));
        let ended_well = [TaskState::Done, TaskState::Verified]
            .iter()
            .any(|state| last.state == state.as_str());
        // A trial cancels what waits for a person.
        let waiting = entries.clone().rev().find(|entry| {
            entry.state == TaskState::Waiting.as_str() && entry.attempt == last.attempt
        });
        let waited = last.state == TaskState::Cancelled.as_str()
            && waiting.is_some_and(|entry| entry.output.is_some())
            && !rejected
                .clone()
                .any(|v| v.task == task && v.attempt == last.attempt);
        let accepted = ended_well || waited;
        let output = match (waited, waiting.and_then(|entry| entry.output.as_deref())) {
            (true, Some(id)) => Some(self.get_blob(run, id)?),
            _ => self.output(run, task)?,
        };
        let spent = self.uses(run, &history)?;
        Ok(Side {
            accepted,
            rejections: rejected.by_ref().count(),
            output,
            reason: last.reason.clone().filter(|_| !accepted),
            used: Spent::of(spent.iter().filter(|a| belongs_to_task(&a.task, task))),
        })
    }
}
