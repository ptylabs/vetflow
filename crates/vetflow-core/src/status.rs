//! How every flow is doing now, from metadata alone, so it needs no key.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use serde::{Serialize, Serializer};

use crate::sql::params;
use crate::store::{millis, now_ms};
use crate::{Error, RunState, Store};

/// How late a schedule may be before it counts as overdue, for a daemon that restarts.
const GRACE: Duration = Duration::from_secs(60);

/// What [`Store::status`] found.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[non_exhaustive]
pub struct Status {
    /// Those that need attention first, and then by project and name.
    pub flows: Vec<FlowStatus>,
    /// How many flows are not listed, because they have not run in that time, no process
    /// has them and nothing is expected of them.
    pub idle_flows: u32,
}

/// One flow in [`Status`]. Replays and runs of other machines do not count.
#[derive(Debug, Clone, PartialEq, Default, Serialize)]
#[non_exhaustive]
pub struct FlowStatus {
    pub project: String,
    pub flow: String,
    /// The newest one, however old it is.
    pub last_run: Option<LastRun>,
    /// How the runs created in that time ended.
    pub succeeded: u32,
    pub failed: u32,
    pub cancelled: u32,
    /// Those created in that time that have not ended.
    pub unfinished: u32,
    /// When a schedule starts the next run, in Unix milliseconds.
    pub next_run: Option<i64>,
    /// Whether some running process has it.
    pub is_served: bool,
    /// What someone should look at, nothing when all is well.
    pub attention: Vec<Attention>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct LastRun {
    pub id: String,
    /// `None` before its first transition.
    pub state: Option<RunState>,
    /// Unix milliseconds.
    pub created_at: i64,
    /// How many instances failed in a run that succeeded.
    pub tolerated_failures: u32,
}

/// Something in a flow that someone should look at.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Attention {
    pub what: Trouble,
    /// The run it is about, `None` when it is about the flow.
    pub run: Option<String>,
    /// Since when, in Unix milliseconds.
    pub since: i64,
    /// The time that the flow allows, for what is late or slow.
    #[serde(rename = "limit_ms", serialize_with = "as_millis")]
    pub limit: Option<Duration>,
}

/// What may be wrong with a flow or a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Trouble {
    /// The newest run that ended failed.
    Failed,
    Stuck,
    /// A run has not ended, and the process that had it is gone.
    Abandoned,
    /// A schedule should have started a run, and no process has the flow.
    Overdue,
    /// The flow has not succeeded for longer than [`Flow::succeeds_every`](crate::Flow::succeeds_every).
    Late,
    /// A run takes longer than [`Flow::takes_at_most`](crate::Flow::takes_at_most).
    Slow,
    /// A run waits for a person or for an event.
    Waiting,
    Paused,
}

fn as_millis<S: Serializer>(time: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error> {
    time.map(millis).serialize(serializer)
}

/// Project and name.
type Key = (String, String);

/// The newest run of a flow that ended.
struct Ended {
    id: String,
    state: Option<RunState>,
    at: i64,
}

impl Store {
    /// How every flow is doing, counting the runs created since `since`, in Unix
    /// milliseconds.
    pub fn status(&self, since: i64) -> Result<Status, Error> {
        let now = now_ms();
        let mut flows: BTreeMap<Key, FlowStatus> = BTreeMap::new();
        for served in self.served_flows()? {
            let flow = entry(&mut flows, (served.project, served.flow));
            flow.is_served = true;
        }
        let served: HashSet<String> = flows.keys().map(|(project, _)| project.clone()).collect();

        let ended = self.add_last_runs(&mut flows)?;
        self.add_counts(&mut flows, since)?;
        self.add_unfinished(&mut flows, now)?;

        // A process that has other flows of the project, and not this one, means that
        // the flow was removed, so nothing is expected of it any more.
        let is_expected = |flow: &FlowStatus| flow.is_served || !served.contains(&flow.project);
        let mut expected = HashSet::new();
        for (key, due) in self.next_runs()? {
            let flow = entry(&mut flows, key.clone());
            if !is_expected(flow) {
                continue;
            }
            flow.next_run = Some(due);
            if !flow.is_served && now - due > millis(GRACE) {
                flow.attention.push(Attention {
                    what: Trouble::Overdue,
                    run: None,
                    since: due,
                    limit: None,
                });
            }
            expected.insert(key);
        }
        for (key, seen, limit) in self.success_limits()? {
            let flow = entry(&mut flows, key.clone());
            if !is_expected(flow) {
                continue;
            }
            // The daemon notes each success, and it may not be running.
            let succeeded = ended.get(&key);
            let succeeded = succeeded.filter(|run| run.state == Some(RunState::Succeeded));
            let since = succeeded.map_or(seen, |run| seen.max(run.at));
            if now - since > millis(limit) {
                flow.attention.push(Attention {
                    what: Trouble::Late,
                    run: None,
                    since,
                    limit: Some(limit),
                });
            }
            expected.insert(key);
        }
        for (key, run) in ended {
            if run.state == Some(RunState::Failed) {
                let failed = Attention {
                    what: Trouble::Failed,
                    run: Some(run.id),
                    since: run.at,
                    limit: None,
                };
                entry(&mut flows, key).attention.insert(0, failed);
            }
        }

        let all = flows.len();
        flows.retain(|key, flow| {
            flow.is_served
                || expected.contains(key)
                || flow.succeeded + flow.failed + flow.cancelled + flow.unfinished > 0
                || flow.attention.iter().any(|one| one.what != Trouble::Failed)
        });
        let mut status = Status {
            idle_flows: (all - flows.len()) as u32,
            flows: flows.into_values().collect(),
        };
        status.flows.sort_by_key(|flow| flow.attention.is_empty());
        Ok(status)
    }

    /// Notes the newest run of each flow, and returns the newest that ended.
    fn add_last_runs(
        &self,
        flows: &mut BTreeMap<Key, FlowStatus>,
    ) -> Result<BTreeMap<Key, Ended>, Error> {
        type Newest = (Key, String, Option<String>);
        let newest: Vec<Newest> = self
            .conn
            .prepare(
                "SELECT r.project, r.flow, MAX(r.id),
                        MAX(CASE WHEN a.run_id IS NULL THEN r.id END)
                 FROM runs r LEFT JOIN active_runs a ON a.run_id = r.id
                 WHERE r.replay_of IS NULL AND r.pulled_at IS NULL
                 GROUP BY r.project, r.flow",
            )?
            .query_map(params![], |r| {
                Ok(((r.get(0)?, r.get(1)?), r.get(2)?, r.get(3)?))
            })?
            .collect::<Result<_, _>>()?;
        let mut all_ended = BTreeMap::new();
        for (key, id, ended) in newest {
            let (state, _) = self.state_and_time(&id)?;
            let (created_at, failed): (i64, u32) = self.conn.query_row(
                "SELECT created_at,
                        (SELECT COUNT(*) FROM transitions t
                         WHERE t.run_id = r.id AND t.state = 'failed'
                           AND t.seq = (SELECT MAX(seq) FROM transitions
                                        WHERE run_id = t.run_id AND task = t.task))
                 FROM runs r WHERE id = ?1",
                [&id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let has_succeeded = state == Some(RunState::Succeeded);
            entry(flows, key.clone()).last_run = Some(LastRun {
                id,
                state,
                created_at,
                tolerated_failures: if has_succeeded { failed } else { 0 },
            });
            if let Some(id) = ended {
                let (state, at) = self.state_and_time(&id)?;
                all_ended.insert(key, Ended { id, state, at });
            }
        }
        Ok(all_ended)
    }

    /// The state of a run and when it began, 0 before its first transition.
    fn state_and_time(&self, run: &str) -> Result<(Option<RunState>, i64), Error> {
        let mut last = self.conn.prepare(
            "SELECT state, at FROM transitions WHERE run_id = ?1 AND task IS NULL
             ORDER BY seq DESC LIMIT 1",
        )?;
        let mut rows = last.query([run])?;
        let Some(row) = rows.next()? else {
            return Ok((None, 0));
        };
        Ok((Some(parse(&row.get::<String>(0)?)?), row.get(1)?))
    }

    fn add_counts(&self, flows: &mut BTreeMap<Key, FlowStatus>, since: i64) -> Result<(), Error> {
        let mut counts = self.conn.prepare(
            "SELECT project, flow, state, COUNT(*) FROM (
                 SELECT r.project, r.flow,
                        (SELECT state FROM transitions t WHERE t.run_id = r.id AND t.task IS NULL
                         ORDER BY seq DESC LIMIT 1) AS state
                 FROM runs r
                 WHERE r.created_at >= ?1 AND r.replay_of IS NULL AND r.pulled_at IS NULL
             ) AS created GROUP BY project, flow, state",
        )?;
        let mut rows = counts.query([since])?;
        while let Some(row) = rows.next()? {
            let flow = entry(flows, (row.get(0)?, row.get(1)?));
            let state: Option<String> = row.get(2)?;
            let count = match state.as_deref().map(parse).transpose()? {
                Some(RunState::Succeeded) => &mut flow.succeeded,
                Some(RunState::Failed) => &mut flow.failed,
                Some(RunState::Cancelled) => &mut flow.cancelled,
                _ => &mut flow.unfinished,
            };
            *count += row.get::<u32>(3)?;
        }
        Ok(())
    }

    /// Notes what is wrong with the runs that have not ended.
    fn add_unfinished(&self, flows: &mut BTreeMap<Key, FlowStatus>, now: i64) -> Result<(), Error> {
        let mut unfinished = self.conn.prepare(
            "SELECT r.project, r.flow, r.id, t.state, t.at, a.lease_until > ?1, s.since, s.at_most_ms
             FROM active_runs a JOIN runs r ON r.id = a.run_id
             JOIN transitions t ON t.seq = (SELECT MAX(seq) FROM transitions
                                            WHERE run_id = r.id AND task IS NULL)
             LEFT JOIN slow_runs s ON s.run_id = r.id
             WHERE r.replay_of IS NULL ORDER BY r.id",
        )?;
        let mut rows = unfinished.query([now])?;
        while let Some(row) = rows.next()? {
            let flow = entry(flows, (row.get(0)?, row.get(1)?));
            let run: String = row.get(2)?;
            let has_process: bool = row.get(5)?;
            let what = match parse(&row.get::<String>(3)?)? {
                RunState::Waiting => Some(Trouble::Waiting),
                RunState::Paused => Some(Trouble::Paused),
                RunState::Stuck => Some(Trouble::Stuck),
                // A daemon that has the flow takes it as soon as it can.
                _ if !has_process && !flow.is_served => Some(Trouble::Abandoned),
                _ => None,
            };
            if let Some(what) = what {
                flow.attention.push(Attention {
                    what,
                    run: Some(run.clone()),
                    since: row.get(4)?,
                    limit: None,
                });
            }
            let limit: Option<i64> = row.get(7)?;
            if let (Some(since), Some(limit)) = (row.get(6)?, limit) {
                flow.attention.push(Attention {
                    what: Trouble::Slow,
                    run: Some(run),
                    since,
                    limit: Some(Duration::from_millis(limit.unsigned_abs())),
                });
            }
        }
        Ok(())
    }

    /// When each flow with schedules runs next.
    fn next_runs(&self) -> Result<Vec<(Key, i64)>, Error> {
        let mut next = self.conn.prepare(
            "SELECT project, flow, MIN(due_at) FROM triggers WHERE due_at IS NOT NULL
             GROUP BY project, flow",
        )?;
        let rows = next.query_map(params![], |r| Ok(((r.get(0)?, r.get(1)?), r.get(2)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// The flows that have to succeed every so often, with when one last did as far as
    /// their daemon knows, and how often.
    fn success_limits(&self) -> Result<Vec<(Key, i64, Duration)>, Error> {
        let mut limits = self
            .conn
            .prepare("SELECT project, flow, since, every_ms FROM expected_flows")?;
        let rows = limits.query_map(params![], |r| {
            let limit = Duration::from_millis(r.get::<i64>(3)?.unsigned_abs());
            Ok(((r.get(0)?, r.get(1)?), r.get(2)?, limit))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
}

fn entry(flows: &mut BTreeMap<Key, FlowStatus>, key: Key) -> &mut FlowStatus {
    let (project, flow) = key.clone();
    flows.entry(key).or_insert_with(|| FlowStatus {
        project,
        flow,
        ..FlowStatus::default()
    })
}

fn parse(state: &str) -> Result<RunState, Error> {
    state.parse().map_err(Error::Corrupt)
}
