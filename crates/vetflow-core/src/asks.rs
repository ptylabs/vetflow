//! Tasks that ask from time to time whether something is ready, and what the store
//! keeps of them meanwhile, so that the wait goes on after a restart.

use std::time::Duration;

use crate::sql::params;
use crate::store::{ensure_owner, millis, now_ms};
use crate::{Error, Store};

/// How long one question may take. One that never got an answer would hold the run for
/// ever.
pub(crate) const ASK_TIMEOUT: Duration = Duration::from_secs(600);

/// How often a task asks and for how long, for
/// [`Task::wait_until`](crate::Task::wait_until).
#[derive(Debug, Clone)]
pub struct WaitUntil {
    pub(crate) every: Duration,
    pub(crate) within: Option<Duration>,
}

impl WaitUntil {
    /// Asks at once, and then so long after each answer. It waits for ever unless
    /// [`WaitUntil::within`] says otherwise.
    pub fn every(every: Duration) -> Self {
        Self {
            every,
            within: None,
        }
    }

    /// Fails the task when it is not ready in this time since it first asked, also
    /// when no process is running then. It asks one last time when the time is up.
    pub fn within(mut self, limit: Duration) -> Self {
        self.within = Some(limit);
        self
    }
}

/// A task that asks from time to time, as [`Store::asks`] lists it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct Asks {
    pub task: String,
    /// When it asked for the first time, in Unix milliseconds.
    pub since: i64,
    /// When it asks next, or since when it asks now.
    pub next_at: i64,
    /// Until when it waits, `None` for ever.
    pub until: Option<i64>,
    /// The questions since the last one that ended, more than one when processes died
    /// while they asked.
    #[serde(skip)]
    pub(crate) unanswered: u32,
}

/// Whether it is time to ask for the row `k` of `asks` by the time `?1`.
pub(crate) const IS_TIME: &str = "k.next_at <= ?1";

impl Store {
    /// The tasks of a run that ask from time to time whether something is ready, those
    /// that ask next first.
    pub fn asks(&self, run_id: &str) -> Result<Vec<Asks>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT task, since, next_at, until, unanswered FROM asks
             WHERE run_id = ?1 ORDER BY next_at, task",
        )?;
        let asks = stmt.query_map([run_id], |r| {
            Ok(Asks {
                task: r.get(0)?,
                since: r.get(1)?,
                next_at: r.get(2)?,
                until: r.get(3)?,
                unanswered: r.get(4)?,
            })
        })?;
        Ok(asks.collect::<Result<_, _>>()?)
    }

    /// Notes that a task asks now, and gives until when it does. Its time begins with
    /// the first question.
    pub(crate) fn begin_ask(
        &mut self,
        [run_id, task, owner]: [&str; 3],
        wait: &WaitUntil,
    ) -> Result<Option<i64>, Error> {
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, run_id, owner)?;
        let now = now_ms();
        let until = wait.within.map(|within| now.saturating_add(millis(within)));
        tx.write(
            "INSERT INTO asks (run_id, task, since, next_at, until, unanswered)
             VALUES (?1, ?2, ?3, ?3, ?4, 1)
             ON CONFLICT (run_id, task) DO UPDATE
                 SET next_at = excluded.next_at, unanswered = asks.unanswered + 1",
            params![run_id, task, now, until],
        )?;
        let until = tx.query_row(
            "SELECT until FROM asks WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(until)
    }

    /// Notes that a question ended without an answer, because nobody let it end.
    pub(crate) fn drop_ask(&self, run_id: &str, task: &str) -> Result<(), Error> {
        self.conn.write(
            "UPDATE asks SET unanswered = 0 WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
        )?;
        Ok(())
    }

    /// Notes that something was not ready yet, and gives when to ask again. That is
    /// `None` when the time was up already as the question began. One that began before
    /// may have missed what came meanwhile, so another one follows.
    pub(crate) fn ask_again(
        &self,
        run_id: &str,
        task: &str,
        every: Duration,
    ) -> Result<Option<i64>, Error> {
        let (began, until): (i64, Option<i64>) = self.conn.query_row(
            "SELECT next_at, until FROM asks WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if until.is_some_and(|until| until <= began) {
            return Ok(None);
        }
        let next = now_ms().saturating_add(millis(every));
        let next = until.map_or(next, |until| next.min(until));
        self.conn.write(
            "UPDATE asks SET unanswered = 0, next_at = ?3 WHERE run_id = ?1 AND task = ?2",
            params![run_id, task, next],
        )?;
        Ok(Some(next))
    }

    /// Forgets since when a task asks, because it no longer does or begins again.
    pub(crate) fn forget_asks(&self, run_id: &str, task: &str) -> Result<(), Error> {
        self.conn.write(
            "DELETE FROM asks WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
        )?;
        Ok(())
    }
}
