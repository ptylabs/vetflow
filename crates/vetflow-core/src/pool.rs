//! Pools, which limit how many tasks run at once, or how often they start, across every run that uses
//! the store, such as the calls that an API allows at a time.

use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Serialize;

use crate::store::{millis, now_ms};
use crate::{Error, Store};

/// How long a run that asked for a slot keeps its turn without asking again.
const TURN: Duration = Duration::from_secs(2);

/// A resource that a number of tasks may use at the same time, or so many times
/// a minute, whatever run, flow or process they belong to. Tasks that name the same pool share its slots.
///
/// ```
/// # use vetflow_core::Pool;
/// # use std::time::Duration;
/// let api = Pool::new("aemet-api", 2);
/// let model = Pool::rate("openai", 50, Duration::from_secs(60));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pool {
    pub(crate) name: String,
    /// No limit when `None`.
    slots: Option<u32>,
    /// How many tasks may start in any stretch of time of that length.
    starts: Option<(u32, Duration)>,
}

impl Pool {
    /// The number of slots is not stored, so each task goes by the one that its
    /// own code gives.
    pub fn new(name: impl Into<String>, slots: u32) -> Self {
        Self {
            name: name.into(),
            slots: Some(slots),
            starts: None,
        }
    }

    /// A pool that limits how often tasks start, and not how many run at once.
    /// No stretch of `every`, wherever it begins, has more than `starts` of them.
    pub fn rate(name: impl Into<String>, starts: u32, every: Duration) -> Self {
        Self {
            name: name.into(),
            slots: None,
            starts: Some((starts, every)),
        }
    }

    /// Adds the limit of [`Pool::rate`] to one with slots.
    pub fn and_rate(mut self, starts: u32, every: Duration) -> Self {
        self.starts = Some((starts, every));
        self
    }

    /// Why it makes no sense, if it does not.
    pub(crate) fn unfit(&self) -> Option<&'static str> {
        if self.name.is_empty() {
            return Some("a pool without a name");
        }
        if self.slots == Some(0) {
            return Some("a pool without slots");
        }
        self.starts
            .is_some_and(|(starts, every)| starts == 0 || every < Duration::from_millis(1))
            .then_some("a pool where no task can start")
    }
}

/// A run that has a task ready and waits for a slot of a pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PoolWait {
    pub pool: String,
    /// The first of its tasks that waits.
    pub task: String,
    /// When it began to wait, in unix milliseconds.
    pub since: i64,
}

impl Store {
    /// Takes a slot of `pool` for a task of a run. False when its limits leave no
    /// room, or when another run has waited for longer. The slot is free again after
    /// [`Store::leave_pool`], or once the lease of the run lapses.
    pub(crate) fn enter_pool(
        &mut self,
        pool: &Pool,
        run_id: &str,
        task: &str,
    ) -> Result<bool, Error> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let now = now_ms();
        let taken: u32 = tx.query_row(
            "SELECT COUNT(*) FROM pool_slots JOIN active_runs USING (run_id)
             WHERE pool = ?1 AND lease_until > ?2",
            params![pool.name, now],
            |r| r.get(0),
        )?;
        let waiting = waiting_since(&tx, &pool.name, run_id)?;
        let (since, seen_at) = waiting.unwrap_or((now, 0));
        let before: u32 = tx.query_row(
            "SELECT COUNT(*) FROM pool_waits
             WHERE pool = ?1 AND run_id <> ?2 AND seen_at > ?3 AND since < ?4",
            params![pool.name, run_id, now - millis(TURN), since],
            |r| r.get(0),
        )?;
        let fits = |used: u32, limit: u32| used.saturating_add(before) < limit;
        let mut enters = pool.slots.is_none_or(|slots| fits(taken, slots));
        if let Some((starts, every)) = pool.starts {
            let recent = tx.query_row(
                "SELECT COUNT(*) FROM pool_starts WHERE pool = ?1 AND at > ?2",
                params![pool.name, now - millis(every)],
                |r| r.get(0),
            )?;
            enters = enters && fits(recent, starts);
        }
        if enters {
            tx.execute(
                "INSERT OR REPLACE INTO pool_slots (pool, run_id, task) VALUES (?1, ?2, ?3)",
                [&pool.name, run_id, task],
            )?;
            tx.execute(
                "DELETE FROM pool_waits WHERE pool = ?1 AND run_id = ?2",
                [&pool.name, run_id],
            )?;
            if let Some((_, every)) = pool.starts {
                tx.execute(
                    "DELETE FROM pool_starts WHERE pool = ?1 AND at <= ?2",
                    params![pool.name, now - millis(every)],
                )?;
                tx.execute(
                    "INSERT INTO pool_starts (pool, at) VALUES (?1, ?2)",
                    params![pool.name, now],
                )?;
            }
        } else if now - seen_at > millis(TURN) / 4 {
            tx.execute(
                "INSERT OR REPLACE INTO pool_waits (pool, run_id, task, since, seen_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![pool.name, run_id, task, since, now],
            )?;
        }
        tx.commit()?;
        Ok(enters)
    }

    pub(crate) fn leave_pool(&self, run_id: &str, task: &str) -> Result<(), Error> {
        self.conn.execute(
            "DELETE FROM pool_slots WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
        )?;
        Ok(())
    }

    /// The pools that a run waits for right now.
    pub fn pool_waits(&self, run_id: &str) -> Result<Vec<PoolWait>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT pool, task, since FROM pool_waits
             WHERE run_id = ?1 AND seen_at > ?2 ORDER BY pool",
        )?;
        let waits = stmt.query_map(params![run_id, now_ms() - millis(TURN)], |r| {
            Ok(PoolWait {
                pool: r.get(0)?,
                task: r.get(1)?,
                since: r.get(2)?,
            })
        })?;
        Ok(waits.collect::<Result<_, _>>()?)
    }
}

/// Since when a run waits for the pool, and when it last asked.
fn waiting_since(conn: &Connection, pool: &str, run_id: &str) -> Result<Option<(i64, i64)>, Error> {
    let waiting = conn.query_row(
        "SELECT since, seen_at FROM pool_waits WHERE pool = ?1 AND run_id = ?2",
        [pool, run_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    );
    Ok(waiting.optional()?)
}

/// Forgets the slots and the turns of a run whose process changes.
pub(crate) fn forget(conn: &Connection, run_id: &str) -> Result<(), Error> {
    conn.execute("DELETE FROM pool_slots WHERE run_id = ?1", [run_id])?;
    conn.execute("DELETE FROM pool_waits WHERE run_id = ?1", [run_id])?;
    Ok(())
}
