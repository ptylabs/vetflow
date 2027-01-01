//! How a flow behaves over many runs, from their metadata alone, so it needs no
//! key.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::str::FromStr;

use crate::sql::params;
use serde::Serialize;

use crate::engine::SPAWNED_BY;
use crate::{Error, RunState, Store, TaskState};

/// The runs of a flow that ended, taken together. Replays are left out, since they
/// take their answers from another run.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[non_exhaustive]
pub struct FlowStats {
    /// Those that ended, which the rest is about.
    pub runs: u32,
    pub succeeded: u32,
    pub failed: u32,
    pub cancelled: u32,
    /// Those that have not ended, which count for nothing else.
    pub unfinished: u32,
    pub duration: Option<Percentiles>,
    pub usage: UsageStats,
    /// In the order that they first ran.
    pub tasks: Vec<TaskStats>,
}

/// One task over the runs of [`FlowStats`]. The instances of a mapped or spawned
/// task count one by one under its name.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[non_exhaustive]
pub struct TaskStats {
    pub task: String,
    pub succeeded: u32,
    pub failed: u32,
    pub skipped: u32,
    pub cancelled: u32,
    /// How many of those that succeeded took their output from the cache.
    pub cached: u32,
    /// Attempts after the first one, for any reason.
    pub retries: u32,
    /// How many times a verifier looked at an output, and turned it down.
    pub checks: u32,
    pub rejections: u32,
    /// How many of these tasks had an output turned down, and how many of those
    /// succeeded in the end.
    pub rejected: u32,
    pub recovered: u32,
    /// Of the body of each attempt, without its verifiers.
    pub duration: Option<Percentiles>,
    /// The part of the time of all the runs, from 0 to 1, that went by while this
    /// was the task they waited for.
    pub critical: f64,
    pub usage: UsageStats,
}

/// In milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Percentiles {
    pub p50: i64,
    pub p95: i64,
}

impl Percentiles {
    /// Each one is a time that some run took, `None` without any.
    fn of(mut times: Vec<i64>) -> Option<Self> {
        times.sort_unstable();
        let at = |percent: usize| {
            let rank = (times.len() * percent).div_ceil(100);
            times.get(rank.saturating_sub(1)).copied()
        };
        Some(Self {
            p50: at(50)?,
            p95: at(95)?,
        })
    }
}

/// What the calls of the tasks and of their verifiers recorded.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize)]
#[non_exhaustive]
pub struct UsageStats {
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// `None` when no call said what it cost.
    pub cost: Option<f64>,
}

impl UsageStats {
    fn add(&mut self, other: Self) {
        self.input_tokens += other.input_tokens;
        self.output_tokens += other.output_tokens;
        self.cost = match (self.cost, other.cost) {
            (Some(a), Some(b)) => Some(a + b),
            (a, b) => a.or(b),
        };
    }
}

/// One transition of a run.
struct Moved {
    task: Option<String>,
    state: String,
    has_output: bool,
    by_task: bool,
    at: i64,
}

/// In Unix milliseconds.
struct Attempt {
    start: i64,
    /// When its body returned.
    returned: i64,
    /// When its verifiers and its approval were over too.
    end: i64,
}

/// What one task did in one run.
#[derive(Default)]
struct InRun {
    state: Option<TaskState>,
    cached: bool,
    attempts: Vec<Attempt>,
    running_since: Option<i64>,
    /// Whether it is a mapped or spawned task or a flow, whose instances or tasks
    /// do the work.
    without_work: bool,
}

/// The figures of a task while they are gathered.
#[derive(Default)]
struct Gathered {
    stats: TaskStats,
    durations: Vec<i64>,
    critical_ms: i64,
}

#[derive(Default)]
struct Gatherer {
    tasks: Vec<Gathered>,
    places: HashMap<String, usize>,
    /// The mapped and spawned tasks, by which an instance is known.
    mapped: HashSet<String>,
}

impl Gatherer {
    /// The figures of the task called `name` in a run, which for an instance
    /// such as `fetch[3]` are those of `fetch`.
    fn of(&mut self, name: &str) -> &mut Gathered {
        let mut brackets = name.match_indices('[').map(|(at, _)| &name[..at]);
        let task = brackets
            .find(|mapped| self.mapped.contains(*mapped))
            .unwrap_or(name);
        let place = *self.places.entry(task.to_owned()).or_insert_with(|| {
            let mut new = Gathered::default();
            new.stats.task = task.to_owned();
            self.tasks.push(new);
            self.tasks.len() - 1
        });
        &mut self.tasks[place]
    }
}

impl Store {
    /// The projects that have runs of a flow with this name.
    pub fn projects_of(&self, flow: &str) -> Result<Vec<String>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT project FROM runs WHERE flow = ?1 AND pulled_at IS NULL
             ORDER BY project",
        )?;
        let projects = stmt.query_map([flow], |r| r.get(0))?;
        Ok(projects.collect::<Result<_, _>>()?)
    }

    /// How the runs of a flow went, those created since `since`, in Unix
    /// milliseconds, when it is given.
    pub fn stats(&self, project: &str, flow: &str, since: Option<i64>) -> Result<FlowStats, Error> {
        let since = since.unwrap_or(i64::MIN);
        let mut stats = FlowStats::default();
        let mut gatherer = Gatherer::default();
        let mut durations = Vec::new();
        // How each task of the runs that ended did.
        let mut ended: HashMap<String, HashMap<String, TaskState>> = HashMap::new();

        let mut runs = self.conn.prepare(
            "SELECT id FROM runs WHERE project = ?1 AND flow = ?2 AND created_at >= ?3
             AND replay_of IS NULL AND pulled_at IS NULL ORDER BY id",
        )?;
        let mut history = self.conn.prepare(
            "SELECT task, state, output IS NOT NULL, actor LIKE ?2 || '%', at
             FROM transitions WHERE run_id = ?1 ORDER BY seq",
        )?;
        for id in runs.query_map(params![project, flow, since], |r| r.get::<String>(0))? {
            let id = id?;
            let moves = history.query_map([&id, SPAWNED_BY], |r| {
                Ok(Moved {
                    task: r.get(0)?,
                    state: r.get(1)?,
                    has_output: r.get(2)?,
                    by_task: r.get(3)?,
                    at: r.get(4)?,
                })
            })?;
            let moves = moves.collect::<Result<Vec<_>, _>>()?;
            let last = moves.iter().rfind(|moved| moved.task.is_none());
            let state = last.map(|moved| parse::<RunState>(&moved.state));
            match state.transpose()? {
                Some(RunState::Succeeded) => stats.succeeded += 1,
                Some(RunState::Failed) => stats.failed += 1,
                Some(RunState::Cancelled) => stats.cancelled += 1,
                _ => {
                    stats.unfinished += 1;
                    continue;
                }
            }
            stats.runs += 1;
            if let (Some(first), Some(last)) = (moves.first(), last) {
                durations.push(last.at - first.at);
            }
            ended.insert(id, add_run(&mut gatherer, &moves)?);
        }

        self.add_verdicts(project, flow, since, &ended, &mut gatherer)?;
        self.add_usage(project, flow, since, &ended, &mut gatherer)?;
        let total_ms: i64 = durations.iter().sum();
        stats.duration = Percentiles::of(durations);
        for task in gatherer.tasks {
            stats.usage.add(task.stats.usage);
            stats.tasks.push(TaskStats {
                duration: Percentiles::of(task.durations),
                critical: task.critical_ms as f64 / total_ms.max(1) as f64,
                ..task.stats
            });
        }
        Ok(stats)
    }

    fn add_verdicts(
        &self,
        project: &str,
        flow: &str,
        since: i64,
        ended: &HashMap<String, HashMap<String, TaskState>>,
        gatherer: &mut Gatherer,
    ) -> Result<(), Error> {
        let mut verdicts = self.conn.prepare(
            "SELECT v.run_id, v.task, COUNT(*), CAST(SUM(1 - v.passed) AS BIGINT)
             FROM runs r JOIN verdicts v ON v.run_id = r.id
             WHERE r.project = ?1 AND r.flow = ?2 AND r.created_at >= ?3
             GROUP BY v.run_id, v.task",
        )?;
        let mut rows = verdicts.query(params![project, flow, since])?;
        while let Some(row) = rows.next()? {
            let (run, task): (String, String) = (row.get(0)?, row.get(1)?);
            let Some(tasks) = ended.get(&run) else {
                continue;
            };
            let (checks, rejections): (u32, u32) = (row.get(2)?, row.get(3)?);
            let stats = &mut gatherer.of(&task).stats;
            stats.checks += checks;
            stats.rejections += rejections;
            if rejections > 0 {
                stats.rejected += 1;
                stats.recovered += u32::from(tasks.get(&task).is_some_and(|s| s.succeeded()));
            }
        }
        Ok(())
    }

    fn add_usage(
        &self,
        project: &str,
        flow: &str,
        since: i64,
        ended: &HashMap<String, HashMap<String, TaskState>>,
        gatherer: &mut Gatherer,
    ) -> Result<(), Error> {
        let mut usage = self.conn.prepare(
            "SELECT s.run_id, s.task, CAST(SUM(s.input_tokens) AS BIGINT),
                    CAST(SUM(s.output_tokens) AS BIGINT), SUM(s.cost)
             FROM runs r JOIN steps s ON s.run_id = r.id
             WHERE r.project = ?1 AND r.flow = ?2 AND r.created_at >= ?3
               AND s.input_tokens IS NOT NULL
             GROUP BY s.run_id, s.task",
        )?;
        let mut rows = usage.query(params![project, flow, since])?;
        while let Some(row) = rows.next()? {
            let run: String = row.get(0)?;
            if ended.contains_key(&run) {
                gatherer
                    .of(&row.get::<String>(1)?)
                    .stats
                    .usage
                    .add(UsageStats {
                        input_tokens: row.get(2)?,
                        output_tokens: row.get(3)?,
                        cost: row.get(4)?,
                    });
            }
        }
        Ok(())
    }
}

/// Adds a run that ended, and gives how each of its tasks did.
fn add_run(gatherer: &mut Gatherer, moves: &[Moved]) -> Result<HashMap<String, TaskState>, Error> {
    let mut order: Vec<&str> = Vec::new();
    let mut tasks: BTreeMap<&str, InRun> = BTreeMap::new();
    for moved in moves {
        let Some(name) = moved.task.as_deref() else {
            continue;
        };
        if !tasks.contains_key(name) {
            order.push(name);
        }
        let task = tasks.entry(name).or_default();
        if let Some(start) = task.running_since.take() {
            let (returned, end) = (moved.at, moved.at);
            task.attempts.push(Attempt {
                start,
                returned,
                end,
            });
        } else if task.state != Some(TaskState::Pending)
            && let Some(attempt) = task.attempts.last_mut()
        {
            attempt.end = moved.at;
        }
        let state = parse::<TaskState>(&moved.state)?;
        if state == TaskState::Running {
            task.running_since = Some(moved.at);
            // They have an output as they start, or are started by another task.
            task.without_work |= moved.has_output || moved.by_task;
        }
        task.cached = state.succeeded() && task.state == Some(TaskState::Pending);
        task.state = Some(state);
    }
    let without_work = tasks.iter().filter(|(_, task)| task.without_work);
    let without_work: Vec<String> = without_work.map(|(name, _)| (*name).to_owned()).collect();
    gatherer.mapped.extend(without_work);

    let mut states = HashMap::new();
    let mut attempts = Vec::new();
    for name in order {
        let task = &tasks[name];
        let Some(state) = task.state.filter(|_| !task.without_work) else {
            continue;
        };
        states.insert(name.to_owned(), state);
        let of_task = gatherer.of(name);
        let stats = &mut of_task.stats;
        match state {
            _ if state.succeeded() => stats.succeeded += 1,
            TaskState::Failed => stats.failed += 1,
            TaskState::Skipped => stats.skipped += 1,
            TaskState::Cancelled => stats.cancelled += 1,
            _ => {}
        }
        stats.cached += u32::from(task.cached);
        let retries = task.attempts.len().saturating_sub(1);
        stats.retries += u32::try_from(retries).unwrap_or(u32::MAX);
        for attempt in &task.attempts {
            of_task.durations.push(attempt.returned - attempt.start);
            attempts.push((attempt.end, attempt.start, name));
        }
    }
    for (name, ms) in critical_path(attempts) {
        gatherer.of(name).critical_ms += ms;
    }
    Ok(states)
}

/// The attempts that set how long a run took, with the time of each one, from
/// attempts given as their end, their start and their task. It goes back from the
/// last one to end, each time to the last that had ended when it started, which is
/// what it was waiting for, be it its input or a free place to run.
fn critical_path(mut attempts: Vec<(i64, i64, &str)>) -> Vec<(&str, i64)> {
    attempts.sort_unstable();
    let mut path = Vec::new();
    while let Some((end, start, task)) = attempts.pop() {
        path.push((task, end - start));
        let before = attempts.partition_point(|(end, _, _)| *end <= start);
        attempts.truncate(before);
    }
    path
}

fn parse<T: FromStr<Err = String>>(text: &str) -> Result<T, Error> {
    text.parse().map_err(Error::Corrupt)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentiles_are_times_that_were_measured() {
        assert_eq!(Percentiles::of(Vec::new()), None);
        let of = |times| Percentiles::of(times).unwrap();
        assert_eq!(of(vec![7]), Percentiles { p50: 7, p95: 7 });
        let hundred = of((1..=100).rev().collect());
        assert_eq!(hundred, Percentiles { p50: 50, p95: 95 });
    }

    #[test]
    fn the_critical_path_leaves_out_what_nobody_waited_for() {
        // `b` and `c` start when `a` ends, and `d` when `c`, the slower, does.
        let attempts = vec![(10, 0, "a"), (15, 10, "b"), (40, 11, "c"), (50, 41, "d")];
        assert_eq!(critical_path(attempts), [("d", 9), ("c", 29), ("a", 10)]);
    }

    /// Adds a run whose transitions are given as `<ms> <task or -> <state>`, with a
    /// `*` after the state of a mapped task that starts.
    fn add(store: &Store, id: &str, created: i64, moves: &[&str]) {
        let run = "INSERT INTO runs (id, project, flow, params, created_at, head)
                   VALUES (?1, 'p', 'f', x'', ?2, '')";
        store.conn.execute(run, params![id, created]).unwrap();
        for moved in moves {
            let parts: Vec<&str> = moved.split(' ').collect();
            let task = Some(parts[1]).filter(|task| *task != "-");
            let state = parts[2].trim_end_matches('*');
            let output = parts[2].ends_with('*').then_some("list");
            if let Some(hash) = output {
                let blob = "INSERT INTO blobs (run_id, hash, data) VALUES (?1, ?2, x'')";
                store.conn.execute(blob, [id, hash]).unwrap();
            }
            store
                .conn
                .execute(
                    "INSERT INTO transitions (run_id, task, state, actor, output, at, hash)
                     VALUES (?1, ?2, ?3, 'scheduler', ?4, ?5, '')",
                    params![id, task, state, output, parts[0].parse::<i64>().unwrap()],
                )
                .unwrap();
        }
    }

    fn add_verdict(store: &Store, id: &str, task: &str, passed: bool) {
        let verdict = "INSERT INTO verdicts
             (run_id, transition, task, attempt, verifier, passed, took_ms, at)
             VALUES (?1, (SELECT MAX(seq) FROM transitions), ?2, 1, 'v', ?3, 0, 0)";
        store
            .conn
            .execute(verdict, params![id, task, passed])
            .unwrap();
    }

    fn add_step(store: &Store, id: &str, task: &str, tokens: u32, cost: Option<f64>) {
        let step = "INSERT INTO steps (run_id, task, attempt, name, nth, request,
             started_at, took_ms, input_tokens, output_tokens, cost)
             VALUES (?1, ?2, 1, 's', 1, x'', 0, 0, ?3, 1, ?4)";
        store
            .conn
            .execute(step, params![id, task, tokens, cost])
            .unwrap();
    }

    #[test]
    fn every_figure_is_the_one_of_a_store_made_by_hand() {
        let store = Store::open(":memory:").unwrap();
        add(
            &store,
            "1",
            1_000,
            &[
                "0 - running",
                "0 fetch pending",
                "0 write pending",
                "0 fetch running",
                "100 fetch pending",
                "300 fetch running",
                // The verifiers take 100 ms and turn it down, and then let it pass.
                "400 fetch done",
                "500 fetch pending",
                "500 fetch running",
                "600 fetch done",
                "700 fetch verified",
                "700 write running",
                "1000 write done",
                "1000 - succeeded",
            ],
        );
        add_verdict(&store, "1", "fetch", false);
        add_verdict(&store, "1", "fetch", true);
        add_step(&store, "1", "fetch", 10, Some(0.5));
        add_step(&store, "1", "write", 20, None);
        add(
            &store,
            "2",
            2_000,
            &[
                "2000 - running",
                "2000 fetch pending",
                "2000 write pending",
                "2000 fetch verified",
                "2000 write running*",
                "2000 write[0] pending",
                "2000 write[1] pending",
                "2000 write[0] running",
                "2000 write[1] running",
                "2100 write[0] done",
                "2500 write[1] failed",
                "2500 write failed",
                "2500 - failed",
            ],
        );
        add_step(&store, "2", "write[1]", 5, Some(0.25));
        add_verdict(&store, "2", "write[1]", false);
        // None of these count, for they have not ended or are another flow's.
        add(
            &store,
            "3",
            3_000,
            &["3000 - running", "3000 fetch running"],
        );
        add_step(&store, "3", "fetch", 1_000, Some(9.0));
        add(&store, "4", 3_000, &["0 - running", "9000 - succeeded"]);
        store
            .conn
            .execute("UPDATE runs SET replay_of = '1' WHERE id = '4'", params![])
            .unwrap();

        let stats = store.stats("p", "f", None).unwrap();
        let of = |p50, p95| Some(Percentiles { p50, p95 });
        let usage = |input_tokens, output_tokens, cost| UsageStats {
            input_tokens,
            output_tokens,
            cost,
        };
        assert_eq!((stats.runs, stats.unfinished), (2, 1));
        assert_eq!((stats.succeeded, stats.failed, stats.cancelled), (1, 1, 0));
        assert_eq!(stats.duration, of(500, 1_000));
        assert_eq!(stats.usage, usage(35, 3, Some(0.75)));
        let fetch = TaskStats {
            task: "fetch".into(),
            succeeded: 2,
            cached: 1,
            retries: 2,
            checks: 2,
            rejections: 1,
            rejected: 1,
            recovered: 1,
            duration: of(100, 100),
            // It held the first run for all but the 200 ms before a retry.
            critical: 500.0 / 1_500.0,
            usage: usage(10, 1, Some(0.5)),
            ..TaskStats::default()
        };
        let write = TaskStats {
            task: "write".into(),
            succeeded: 2,
            failed: 1,
            checks: 1,
            rejections: 1,
            rejected: 1,
            duration: of(300, 500),
            critical: 800.0 / 1_500.0,
            usage: usage(25, 2, Some(0.25)),
            ..TaskStats::default()
        };
        assert_eq!(stats.tasks, [fetch, write]);

        assert_eq!(store.stats("p", "f", Some(1_500)).unwrap().runs, 1);
        assert_eq!(store.stats("q", "f", None).unwrap(), FlowStats::default());
        assert_eq!(store.projects_of("f").unwrap(), ["p"]);
    }
}
