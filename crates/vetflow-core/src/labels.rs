//! Which labelled data each task handles, going by what the tasks of a flow
//! declare, and the policies on where it may go. Both are worked out from the
//! plan alone, so a flow that breaks a policy is refused before it runs.
//!
//! Limit: it only knows what tasks declare. A body that sends data somewhere
//! and does not say so is not stopped.

use std::collections::{BTreeMap, BTreeSet};

use crate::flow::{Plan, Planned};
use crate::{RunIf, Task, TaskState};

/// A rule of a flow about where data with some label may not go. See
/// [`crate::Flow::policy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    label: String,
    /// The destinations it denies, or `None` for all of them.
    to: Option<Vec<String>>,
}

impl Policy {
    /// Keeps data labelled `label` from being sent anywhere.
    pub fn deny(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            to: None,
        }
    }

    /// Denies only these destinations, named as in [`Task::sends_to`].
    pub fn to<I, S>(mut self, destinations: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.to = Some(destinations.into_iter().map(Into::into).collect());
        self
    }

    fn denies(&self, destination: &String) -> bool {
        self.to.as_ref().is_none_or(|to| to.contains(destination))
    }

    /// Why it makes no sense, if it does not.
    pub(crate) fn unfit(&self) -> Option<String> {
        if self.label.is_empty() {
            return Some("a policy has an empty label".into());
        }
        let label = &self.label;
        let to = self.to.as_ref()?;
        if to.is_empty() {
            return Some(format!("the policy on `{label}` denies no destination"));
        }
        to.iter()
            .any(String::is_empty)
            .then(|| format!("the policy on `{label}` has an empty destination"))
    }
}

/// The labels of the data around one task.
#[derive(Default)]
pub(crate) struct Labels {
    /// Each label of what it reads, with where that comes from.
    read: BTreeMap<String, String>,
    /// The labels of what it reads and of what it makes.
    handled: Vec<String>,
    /// The labels of its output once that counts.
    output: Vec<String>,
    /// For a task that is a flow, the labels of the params of that flow.
    params: Vec<String>,
}

impl Labels {
    /// The labels of what `task` has left behind in `state`. What it removes
    /// is only gone once its output has been checked.
    pub fn at(&self, task: &Task, state: TaskState) -> &[String] {
        let counts = match state {
            TaskState::Verified => true,
            TaskState::Done => !task.checked(),
            _ => false,
        };
        if counts { &self.output } else { &self.handled }
    }
}

/// The labels around each task of the plan, by position.
pub(crate) fn spread(plan: &Plan<'_>) -> Vec<Labels> {
    let mut all: Vec<Labels> = plan.tasks.iter().map(|_| Labels::default()).collect();
    for &i in &plan.order {
        let Planned { task, parent, .. } = &plan.tasks[i];
        let mut found = Labels::default();
        if let Some(parent) = *parent {
            let source = format!("the params of `{}`", plan.tasks[parent].name);
            for label in &all[parent].params {
                found.read.insert(label.clone(), source.clone());
            }
            // Without a function that makes them, the params of a flow are
            // those of the flow around it.
            found.params.clone_from(&all[parent].params);
        }
        for &dep in &plan.deps[i] {
            let source = &plan.tasks[dep];
            let labels = if reads_unchecked(task, source.task) {
                &all[dep].handled
            } else {
                &all[dep].output
            };
            for label in labels {
                found
                    .read
                    .entry(label.clone())
                    .or_insert_with(|| format!("`{}`", source.name));
            }
        }
        if task.makes_params() {
            found.params = found.read.keys().cloned().collect();
        }
        let handled: BTreeSet<&String> = found.read.keys().chain(&task.labels).collect();
        found.handled = handled.into_iter().cloned().collect();
        // A flow gives the output of one of its tasks, which come later.
        if task.inner.is_none() {
            found.output.clone_from(&found.handled);
            found.output.retain(|label| !task.removes.contains(label));
        }
        all[i] = found;
        give_to_flows(plan, &mut all, i);
    }
    all
}

/// Whether `task` gets something from `dep` that no verifier has looked at.
/// That is what `dep` spawns it with, and the reasons of its failures.
fn reads_unchecked(task: &Task, dep: &Task) -> bool {
    dep.may_spawn(task) || task.run_if != RunIf::AllSucceeded || dep.tolerated() > 0
}

/// Hands the labels of the output of task `i` to every flow whose output it is.
fn give_to_flows(plan: &Plan<'_>, all: &mut [Labels], mut i: usize) {
    while let Some(flow) = plan.tasks[i].parent
        && plan.tasks[flow].task.gives_output_of(plan.tasks[i].task)
    {
        all[flow].output = all[i].output.clone();
        i = flow;
    }
}

/// The first task that breaks a policy of its flow or of one around it, as
/// the name of that flow and why.
pub(crate) fn broken_policy(plan: &Plan<'_>) -> Option<(String, String)> {
    for (planned, labels) in plan.tasks.iter().zip(&plan.labels) {
        // A flow sends nothing itself, its tasks do.
        if planned.task.inner.is_some() {
            continue;
        }
        let mut around = Some(planned);
        while let Some(at) = around {
            let broken = at.flow.policies.iter();
            if let Some(why) = broken.filter_map(|p| breaks(p, planned, labels)).next() {
                return Some((at.flow.name.clone(), why));
            }
            around = at.parent.map(|parent| &plan.tasks[parent]);
        }
    }
    None
}

fn breaks(policy: &Policy, planned: &Planned<'_>, labels: &Labels) -> Option<String> {
    let label = &policy.label;
    if !labels.handled.contains(label) {
        return None;
    }
    let Planned { name, task, .. } = planned;
    let source = labels.read.get(label);
    let declared = task.sends_to.iter().flatten();
    let mut destinations = declared.chain(&task.verifiers_send_to);
    if let Some(to) = destinations.find(|to| policy.denies(to)) {
        let what = match source {
            Some(source) => format!("what it reads from {source}"),
            None => "what it makes".into(),
        };
        return Some(format!(
            "task `{name}` sends to `{to}` {what}, labelled `{label}`, and a policy denies it"
        ));
    }
    let source = source.filter(|_| task.sends_to.is_none())?;
    Some(format!(
        "task `{name}` reads from {source} data labelled `{label}`, which has a policy, \
         and does not say with sends_to where it sends it"
    ))
}
