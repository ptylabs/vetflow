//! Flows that have not succeeded for too long and runs that take too long, which nobody
//! hears about from the end of a run.

use std::fmt;
use std::time::Duration;

use crate::sql::params;
use crate::store::{millis, now_ms};
use crate::{Error, Flow, RunState, Store};

/// How many transitions are read again each time, since in Postgres one can appear after
/// others with a higher number.
const READ_AGAIN: i64 = 1000;

/// What is late, for the hook of [`Flow::on_late`]. Written as text it is a sentence.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Late {
    pub project: String,
    pub flow: String,
    /// The run that takes too long, `None` when it is the flow that has not succeeded.
    pub run_id: Option<String>,
    /// When the flow last succeeded, or when the run began. Unix ms.
    pub since: i64,
    /// The limit that the flow declares.
    pub limit: Duration,
    /// Whether the flow has succeeded again, or the run has ended.
    pub is_over: bool,
    /// How that run ended.
    pub ended: Option<RunState>,
}

impl fmt::Display for Late {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (flow, limit) = (&self.flow, in_words(self.limit));
        match (&self.run_id, self.ended) {
            (None, _) if self.is_over => write!(f, "{flow} has succeeded again"),
            (None, _) => write!(f, "{flow} has not succeeded for more than {limit}"),
            (Some(run), Some(state)) => {
                write!(
                    f,
                    "run {run} of {flow}, which took more than {limit}, ended as {state}"
                )
            }
            (Some(run), None) => {
                write!(
                    f,
                    "run {run} of {flow} has been going for more than {limit}"
                )
            }
        }
    }
}

/// Such as `1d 2h`, with the units that are not zero.
fn in_words(time: Duration) -> String {
    let seconds = time.as_secs();
    let units = [
        (seconds / 86_400, "d"),
        (seconds / 3_600 % 24, "h"),
        (seconds / 60 % 60, "m"),
        (seconds % 60, "s"),
        (time.subsec_millis().into(), "ms"),
    ];
    let words: Vec<String> = units
        .iter()
        .filter(|(count, _)| *count > 0)
        .map(|(count, unit)| format!("{count}{unit}"))
        .collect();
    words.join(" ")
}

/// How long a run has been going until `now`, given its states with when each began.
/// The time that it waited or was paused does not count, nor what came before it ended
/// and was tried again.
fn going_for(states: &[(RunState, i64)], now: i64) -> i64 {
    let mut total = 0;
    let ends = states.iter().skip(1).map(|(_, at)| *at).chain([now]);
    for ((state, began), ended) in states.iter().zip(ends) {
        match state {
            RunState::Waiting | RunState::Paused => {}
            RunState::Succeeded | RunState::Failed | RunState::Cancelled => total = 0,
            RunState::Running | RunState::Stuck => total += ended - began,
        }
    }
    total
}

impl Store {
    /// What became late in `flow` since the last time that some process asked, and what
    /// no longer is. Each thing is told once, whoever asks.
    pub(crate) fn news_of_late(&mut self, flow: &Flow) -> Result<Vec<Late>, Error> {
        let mut news = Vec::new();
        news.extend(self.news_of_success(flow)?);
        news.extend(self.news_of_slow_runs(flow)?);
        Ok(news)
    }

    fn news_of_success(&mut self, flow: &Flow) -> Result<Option<Late>, Error> {
        let of = [flow.project.as_str(), flow.name.as_str()];
        let Some(limit) = flow.succeeds_every else {
            self.conn.write(
                "DELETE FROM expected_flows WHERE project = ?1 AND flow = ?2",
                of,
            )?;
            return Ok(None);
        };
        let now = now_ms();
        let tx = self.conn.transaction()?;
        // A flow that is new begins to count now, so that it is not late at once.
        tx.write(
            "INSERT INTO expected_flows (project, flow, every_ms, since, seen)
             VALUES (?1, ?2, ?3, ?4, (SELECT COALESCE(MAX(seq), 0) FROM transitions))
             ON CONFLICT (project, flow) DO UPDATE SET every_ms = ?3",
            params![flow.project, flow.name, millis(limit), now],
        )?;
        tx.write(
            "UPDATE expected_flows SET
                since = COALESCE((
                    SELECT MAX(t.at) FROM transitions t JOIN runs r ON r.id = t.run_id
                    WHERE t.seq > expected_flows.seen AND t.task IS NULL AND t.state = 'succeeded'
                      AND r.project = ?1 AND r.flow = ?2 AND r.replay_of IS NULL
                      AND r.pulled_at IS NULL AND t.at > expected_flows.since), since),
                seen = (SELECT COALESCE(MAX(seq), 0) - ?3 FROM transitions)
             WHERE project = ?1 AND flow = ?2",
            params![flow.project, flow.name, READ_AGAIN],
        )?;
        let (since, was_late): (i64, bool) = tx.query_row(
            "SELECT since, is_late FROM expected_flows WHERE project = ?1 AND flow = ?2",
            of,
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let is_late = now - since > millis(limit);
        tx.write(
            "UPDATE expected_flows SET is_late = ?3 WHERE project = ?1 AND flow = ?2",
            params![flow.project, flow.name, is_late],
        )?;
        tx.commit()?;
        Ok((is_late != was_late).then(|| Late {
            project: flow.project.clone(),
            flow: flow.name.clone(),
            run_id: None,
            since,
            limit,
            is_over: was_late,
            ended: None,
        }))
    }

    fn news_of_slow_runs(&mut self, flow: &Flow) -> Result<Vec<Late>, Error> {
        let of = [flow.project.as_str(), flow.name.as_str()];
        let now = now_ms();
        let tx = self.conn.transaction()?;
        let mut news = Vec::new();
        let late = |run_id: &str, since, limit, ended: Option<RunState>| Late {
            project: flow.project.clone(),
            flow: flow.name.clone(),
            run_id: Some(run_id.to_owned()),
            since,
            limit,
            is_over: ended.is_some(),
            ended,
        };
        if let Some(limit) = flow.takes_at_most {
            let going: Vec<String> = tx
                .prepare(
                    "SELECT r.id FROM active_runs a JOIN runs r ON r.id = a.run_id
                     WHERE r.project = ?1 AND r.flow = ?2 AND r.replay_of IS NULL
                       AND r.id NOT IN (SELECT run_id FROM slow_runs)
                     ORDER BY r.id",
                )?
                .query_map(of, |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            for run in going {
                let states = run_states(&tx, &run)?;
                if going_for(&states, now) <= millis(limit) {
                    continue;
                }
                let since = states.first().map_or(now, |(_, at)| *at);
                tx.write(
                    "INSERT INTO slow_runs (run_id, since, at_most_ms) VALUES (?1, ?2, ?3)",
                    params![run, since, millis(limit)],
                )?;
                news.push(late(&run, since, limit, None));
            }
        }
        let over: Vec<(String, i64, i64)> = tx
            .prepare(
                "SELECT s.run_id, s.since, s.at_most_ms FROM slow_runs s
                 JOIN runs r ON r.id = s.run_id
                 WHERE r.project = ?1 AND r.flow = ?2
                   AND s.run_id NOT IN (SELECT run_id FROM active_runs)
                 ORDER BY s.run_id",
            )?
            .query_map(of, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<Result<_, _>>()?;
        for (run, since, limit) in over {
            tx.write("DELETE FROM slow_runs WHERE run_id = ?1", [&run])?;
            let limit = Duration::from_millis(limit.unsigned_abs());
            let ended = run_states(&tx, &run)?.last().map(|(state, _)| *state);
            news.push(late(&run, since, limit, ended));
        }
        tx.commit()?;
        Ok(news)
    }
}

/// The states that a run has gone through, with when each began.
fn run_states(conn: &crate::sql::Connection, run_id: &str) -> Result<Vec<(RunState, i64)>, Error> {
    let states: Vec<(String, i64)> = conn
        .prepare(
            "SELECT state, at FROM transitions WHERE run_id = ?1 AND task IS NULL ORDER BY seq",
        )?
        .query_map([run_id], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let parsed = states.into_iter().map(|(state, at)| {
        let state = state.parse().map_err(Error::Corrupt)?;
        Ok((state, at))
    });
    parsed.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_time_that_a_run_was_going_counts() {
        use RunState::{Failed, Paused, Running, Stuck, Waiting};
        assert_eq!(going_for(&[(Running, 10)], 30), 20);
        let waited = [(Running, 0), (Waiting, 5), (Running, 100), (Paused, 110)];
        assert_eq!(going_for(&waited, 1_000), 15);
        let again = [(Running, 0), (Failed, 50), (Running, 70), (Stuck, 80)];
        assert_eq!(going_for(&again, 100), 30);
    }

    #[test]
    fn a_limit_reads_as_people_write_it() {
        assert_eq!(in_words(Duration::from_secs(93_600)), "1d 2h");
        assert_eq!(in_words(Duration::from_secs(90)), "1m 30s");
        assert_eq!(in_words(Duration::from_millis(20)), "20ms");
    }
}
