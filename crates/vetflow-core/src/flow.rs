//! Declaring flows and tasks, and validating them into an executable plan.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::channel::RunKey;
use crate::{Error, Logger, Secret, SecretRef};

/// Error returned by a task body. Any `std::error::Error` converts into it, so
/// task bodies can use `?`.
#[derive(Debug, Clone)]
pub struct TaskError {
    message: String,
    pub(crate) retry: bool,
}

impl TaskError {
    pub fn msg(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry: true,
        }
    }

    /// An error that fails the task straight away, without the retries it
    /// has left, for failures that another attempt cannot fix.
    pub fn fatal(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry: false,
        }
    }
}

impl<E: std::error::Error> From<E> for TaskError {
    fn from(err: E) -> Self {
        Self::msg(err.to_string())
    }
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

/// What a task body receives: run parameters, the outputs of its
/// dependencies, its secrets, a log, and a token that fires when the attempt
/// must stop.
pub struct TaskCtx {
    pub run_id: String,
    pub task: String,
    pub attempt: u32,
    pub params: Arc<Value>,
    pub inputs: BTreeMap<String, Value>,
    /// The dependencies that did not succeed, by name, each with its state
    /// and the reason, such as `failed: timed out after 5s`. Only a task
    /// that runs with [`RunIf::AllDone`] or [`RunIf::AnyFailed`] can see any.
    pub failures: BTreeMap<String, String>,
    pub cancel: CancellationToken,
    pub(crate) secrets: BTreeMap<String, Arc<Secret>>,
    pub(crate) logger: Logger,
    /// The run's key pair, for the channel of `process` tasks.
    pub(crate) run_key: Arc<RunKey>,
}

impl TaskCtx {
    /// Output of the dependency `task`, deserialised into `T`.
    pub fn input<T: serde::de::DeserializeOwned>(&self, task: &str) -> Result<T, TaskError> {
        let value = self
            .inputs
            .get(task)
            .ok_or_else(|| TaskError::msg(format!("no input from task `{task}`")))?;
        Ok(T::deserialize(value)?)
    }

    /// Runs synchronous work, such as parsing a large file or heavy
    /// computation, on a thread meant for blocking, so the other tasks of the
    /// run and the lease renewal carry on meanwhile. A panic in `work` becomes
    /// a task error.
    ///
    /// Limit: blocking code cannot be interrupted. On a timeout or a cancel
    /// the task ends straight away, but the thread keeps running until `work`
    /// returns. To stop early, `work` can check a clone of `ctx.cancel`.
    pub async fn blocking<F, T>(&self, work: F) -> Result<T, TaskError>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        match tokio::task::spawn_blocking(work).await {
            Ok(value) => Ok(value),
            Err(err) if err.is_panic() => {
                let payload = err.into_panic();
                let message = if let Some(text) = payload.downcast_ref::<&str>() {
                    text.to_string()
                } else if let Some(text) = payload.downcast_ref::<String>() {
                    text.clone()
                } else {
                    "no message".to_string()
                };
                Err(TaskError::msg(format!("blocking work panicked: {message}")))
            }
            Err(_) => Err(TaskError::msg("blocking work was aborted")),
        }
    }

    /// Adds `line` to this attempt's log, which `vetflow logs` shows. The
    /// task's secrets are replaced in it before it is saved.
    pub fn log(&self, line: impl AsRef<str>) {
        self.logger.log(line);
    }

    /// A copy of what [`TaskCtx::log`] writes with, for code that runs
    /// apart from the body, such as [`TaskCtx::blocking`] work.
    pub fn logger(&self) -> Logger {
        self.logger.clone()
    }

    /// The secret the task declared under `name`.
    pub fn secret(&self, name: &str) -> Result<&Secret, TaskError> {
        self.secrets
            .get(name)
            .map(|secret| secret.as_ref())
            .ok_or_else(|| TaskError::msg(format!("no secret `{name}` declared")))
    }
}

pub(crate) type TaskFuture = Pin<Box<dyn Future<Output = Result<Value, TaskError>> + Send>>;
pub(crate) type TaskFn = Arc<dyn Fn(TaskCtx) -> TaskFuture + Send + Sync>;

/// When a task runs, given how its dependencies ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RunIf {
    /// Every dependency succeeded. One that did not skips the task.
    #[default]
    AllSucceeded,
    /// Every dependency ended, whatever the result. For cleaning up.
    AllDone,
    /// Every dependency ended and at least one did not succeed, because it
    /// failed, was skipped or was cancelled. Otherwise the task is skipped.
    /// For reporting a failure.
    AnyFailed,
}

/// One unit of work: a body plus the options that control how it is run.
#[derive(Clone)]
pub struct Task {
    pub(crate) name: String,
    pub(crate) after: Vec<String>,
    pub(crate) retries: u32,
    pub(crate) retry_delay: Duration,
    pub(crate) timeout: Option<Duration>,
    pub(crate) cache: bool,
    pub(crate) version: String,
    pub(crate) secrets: BTreeMap<String, SecretRef>,
    pub(crate) run_if: RunIf,
    pub(crate) body: TaskFn,
}

impl Task {
    pub fn new<F, Fut>(name: impl Into<String>, body: F) -> Self
    where
        F: Fn(TaskCtx) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, TaskError>> + Send + 'static,
    {
        Self {
            name: name.into(),
            after: Vec::new(),
            retries: 0,
            retry_delay: Duration::from_millis(200),
            timeout: None,
            cache: false,
            version: "1".into(),
            secrets: BTreeMap::new(),
            run_if: RunIf::AllSucceeded,
            body: Arc::new(move |ctx| Box::pin(body(ctx))),
        }
    }

    /// Tasks that must be `done` before this one starts. Their outputs become
    /// this task's inputs.
    pub fn after<I, S>(mut self, tasks: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.after.extend(tasks.into_iter().map(Into::into));
        self
    }

    /// Extra attempts after an error, timeout or panic, with exponential backoff.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = retries;
        self
    }

    /// How long to wait before the first retry, 200 ms unless set. The wait
    /// doubles after each failure, up to 256 times this first wait.
    pub fn retry_delay(mut self, delay: Duration) -> Self {
        self.retry_delay = delay;
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Reuse a stored output when name, version, inputs and params match.
    pub fn cache(mut self, cache: bool) -> Self {
        self.cache = cache;
        self
    }

    /// A secret the task reads with `ctx.secret(name)`. It is read again for
    /// every attempt, and its value is removed from the task's errors and
    /// outputs before they are stored.
    pub fn secret(mut self, name: impl Into<String>, source: SecretRef) -> Self {
        self.secrets.insert(name.into(), source);
        self
    }

    /// When the task runs, given how its dependencies ended. By default only
    /// when all of them succeeded. With another rule, a dependency that did
    /// not succeed gives `null` as its input and appears in `ctx.failures`.
    pub fn run_if(mut self, rule: RunIf) -> Self {
        self.run_if = rule;
        self
    }

    /// Part of the cache key.
    /// Limit: Rust task code is not hashed; bump the version when the body
    /// changes, or cached outputs of the old body are reused.
    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }
}

/// A named set of tasks and their dependencies, belonging to a project.
#[derive(Clone)]
pub struct Flow {
    pub(crate) project: String,
    pub(crate) name: String,
    pub(crate) max_parallel: usize,
    pub(crate) tasks: Vec<Task>,
}

impl Flow {
    /// A flow of the project named after the running program, see
    /// [`Flow::in_project`].
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            project: program_name(),
            name: name.into(),
            max_parallel: 4,
            tasks: Vec::new(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The project the flow belongs to. Runs are listed by project, and two
    /// projects never share cached outputs, even with flows of the same name
    /// in one store. It defaults to the name of the running program, and
    /// `.in_project(env!("CARGO_PKG_NAME"))` names it after the crate instead.
    pub fn in_project(mut self, project: impl Into<String>) -> Self {
        self.project = project.into();
        self
    }

    pub fn project(&self) -> &str {
        &self.project
    }

    /// Maximum number of tasks running at the same time.
    pub fn max_parallel(mut self, n: usize) -> Self {
        self.max_parallel = n;
        self
    }

    pub fn task(mut self, task: Task) -> Self {
        self.tasks.push(task);
        self
    }

    /// The flow as a Mermaid graph, which GitHub, GitLab and many
    /// documentation sites draw. Each task is a node, in the order the tasks
    /// were added, followed by one arrow per dependency.
    ///
    /// A task keeps its name as the node id when Mermaid accepts it as one.
    /// Otherwise, as with spaces, dashes or the word `end`, the node gets the
    /// id `t` plus its position and shows the name as its label.
    pub fn to_mermaid(&self) -> String {
        let ids: HashMap<&str, String> = self
            .tasks
            .iter()
            .enumerate()
            .map(|(i, task)| {
                let id = if is_mermaid_id(&task.name) {
                    task.name.clone()
                } else {
                    format!("t{i}")
                };
                (task.name.as_str(), id)
            })
            .collect();
        let mut graph = String::from("graph TD\n");
        for task in &self.tasks {
            let id = &ids[task.name.as_str()];
            if *id == task.name {
                graph.push_str(&format!("    {id}\n"));
            } else {
                let label = task.name.replace('"', "#quot;");
                graph.push_str(&format!("    {id}[\"{label}\"]\n"));
            }
        }
        for task in &self.tasks {
            for dep in &task.after {
                // An unknown dependency has no node. Running the flow reports it.
                if let Some(from) = ids.get(dep.as_str()) {
                    graph.push_str(&format!("    {from} --> {}\n", ids[task.name.as_str()]));
                }
            }
        }
        graph
    }

    /// Checks that the flow can run: a project name, unique task names,
    /// dependencies on tasks of the flow and no cycles. Running the flow
    /// checks the same, this tells before.
    pub fn check(&self) -> Result<(), Error> {
        self.plan().map(|_| ())
    }

    /// Checks names, dependencies and cycles, and indexes the graph.
    pub(crate) fn plan(&self) -> Result<Plan, Error> {
        let invalid = |msg: String| Err(Error::InvalidFlow(format!("{}: {msg}", self.name)));
        if self.project.is_empty() {
            return invalid("the project name is empty".into());
        }
        if self.max_parallel == 0 {
            return invalid("max_parallel must be at least 1".into());
        }
        let mut index = HashMap::with_capacity(self.tasks.len());
        for (i, task) in self.tasks.iter().enumerate() {
            if index.insert(task.name.as_str(), i).is_some() {
                return invalid(format!("duplicate task `{}`", task.name));
            }
        }
        let mut deps = vec![Vec::new(); self.tasks.len()];
        let mut dependents = vec![Vec::new(); self.tasks.len()];
        for (i, task) in self.tasks.iter().enumerate() {
            for dep in &task.after {
                let Some(&d) = index.get(dep.as_str()) else {
                    return invalid(format!("task `{}` depends on unknown `{dep}`", task.name));
                };
                if !deps[i].contains(&d) {
                    deps[i].push(d);
                    dependents[d].push(i);
                }
            }
        }
        // Kahn's algorithm: if not every task can be ordered, there is a cycle.
        let mut indegree: Vec<usize> = deps.iter().map(Vec::len).collect();
        let mut queue: VecDeque<usize> =
            (0..indegree.len()).filter(|&i| indegree[i] == 0).collect();
        let mut order = Vec::with_capacity(self.tasks.len());
        while let Some(i) = queue.pop_front() {
            order.push(i);
            for &j in &dependents[i] {
                indegree[j] -= 1;
                if indegree[j] == 0 {
                    queue.push_back(j);
                }
            }
        }
        if order.len() != self.tasks.len() {
            let stuck: Vec<_> = (0..indegree.len())
                .filter(|&i| indegree[i] > 0)
                .map(|i| self.tasks[i].name.as_str())
                .collect();
            return invalid(format!("dependency cycle among {}", stuck.join(", ")));
        }
        let index = index
            .into_iter()
            .map(|(name, i)| (name.to_owned(), i))
            .collect();
        Ok(Plan {
            order,
            deps,
            dependents,
            index,
        })
    }
}

/// Validated graph, by task position in `Flow::tasks`.
pub(crate) struct Plan {
    /// Topological order: every task after its dependencies.
    pub order: Vec<usize>,
    pub deps: Vec<Vec<usize>>,
    pub dependents: Vec<Vec<usize>>,
    pub index: HashMap<String, usize>,
}

impl Plan {
    /// Every task reachable from `start` through dependents, excluding `start`.
    pub fn downstream(&self, start: usize) -> Vec<usize> {
        let mut seen = vec![false; self.deps.len()];
        let mut stack = self.dependents[start].clone();
        let mut out = Vec::new();
        while let Some(i) = stack.pop() {
            if !std::mem::replace(&mut seen[i], true) {
                out.push(i);
                stack.extend(&self.dependents[i]);
            }
        }
        out
    }
}

/// Name of the running program without its extension, such as `etl` for
/// `target/release/etl` or `etl.exe`.
fn program_name() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|path| path.file_stem()?.to_str().map(String::from))
        .unwrap_or_else(|| "default".into())
}

/// Whether Mermaid can use `name` as a node id as it is. Ids that look like
/// the generated `t0`, `t1`… are left out too, so the two never collide.
fn is_mermaid_id(name: &str) -> bool {
    const KEYWORDS: [&str; 10] = [
        "end",
        "graph",
        "flowchart",
        "subgraph",
        "style",
        "class",
        "classDef",
        "click",
        "linkStyle",
        "direction",
    ];
    let mut chars = name.chars();
    let starts_with_letter = chars.next().is_some_and(|c| c.is_ascii_alphabetic());
    let generated =
        name.len() > 1 && name.starts_with('t') && name[1..].chars().all(|c| c.is_ascii_digit());
    starts_with_letter
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !generated
        && !KEYWORDS.contains(&name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn noop(name: &str) -> Task {
        Task::new(name, |_| async { Ok(Value::Null) })
    }

    #[test]
    fn mermaid_of_a_chain_a_diamond_and_a_lone_task() {
        let chain = Flow::new("f")
            .task(noop("extract"))
            .task(noop("transform").after(["extract"]))
            .task(noop("load").after(["transform"]));
        assert_eq!(
            chain.to_mermaid(),
            "graph TD\n    extract\n    transform\n    load\n    \
             extract --> transform\n    transform --> load\n"
        );

        let diamond = Flow::new("f")
            .task(noop("a"))
            .task(noop("b").after(["a"]))
            .task(noop("c").after(["a"]))
            .task(noop("d").after(["b", "c"]))
            .task(noop("alone"));
        assert_eq!(
            diamond.to_mermaid(),
            "graph TD\n    a\n    b\n    c\n    d\n    alone\n    \
             a --> b\n    a --> c\n    b --> d\n    c --> d\n"
        );
    }

    #[test]
    fn mermaid_labels_names_it_cannot_use_as_ids() {
        let flow = Flow::new("f")
            .task(noop("fetch-data"))
            .task(noop("say \"hi\"").after(["fetch-data"]))
            .task(noop("end").after(["say \"hi\""]))
            .task(noop("t0"));
        assert_eq!(
            flow.to_mermaid(),
            "graph TD\n    t0[\"fetch-data\"]\n    t1[\"say #quot;hi#quot;\"]\n    \
             t2[\"end\"]\n    t3[\"t0\"]\n    t0 --> t1\n    t1 --> t2\n"
        );
    }

    #[test]
    fn rejects_unknown_dependency() {
        let flow = Flow::new("f").task(noop("a").after(["missing"]));
        assert!(
            matches!(flow.plan(), Err(Error::InvalidFlow(m)) if m.contains("unknown `missing`"))
        );
    }

    #[test]
    fn rejects_duplicates_and_cycles() {
        let dup = Flow::new("f").task(noop("a")).task(noop("a"));
        assert!(dup.plan().is_err());
        let cycle = Flow::new("f")
            .task(noop("a").after(["c"]))
            .task(noop("b").after(["a"]))
            .task(noop("c").after(["b"]))
            .task(noop("free"));
        let Err(Error::InvalidFlow(msg)) = cycle.plan() else {
            panic!("cycle accepted")
        };
        assert!(msg.contains("a, b, c") && !msg.contains("free"), "{msg}");
    }

    #[test]
    fn downstream_is_transitive() {
        let flow = Flow::new("f")
            .task(noop("a"))
            .task(noop("b").after(["a"]))
            .task(noop("c").after(["b"]))
            .task(noop("d"));
        let plan = flow.plan().unwrap();
        let mut down = plan.downstream(0);
        down.sort();
        assert_eq!(down, vec![1, 2]);
    }
}
