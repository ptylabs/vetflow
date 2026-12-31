//! Pools, which limit how many tasks run at once, or how often they start,
//! across every run that uses the store, such as the calls that an API allows at
//! a time.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::sql::{Connection, Optional, params};
use serde::Serialize;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::store::{millis, now_ms};
use crate::{Error, Store, TaskError};

/// How long a run that asked for a slot keeps its turn without asking again.
pub(crate) const TURN: Duration = Duration::from_secs(2);

/// How often a call that waits for its turn asks again.
const ASK_AGAIN: Duration = Duration::from_millis(50);

/// A resource that a number of tasks may use at the same time, or so many times
/// a minute, whatever run, flow or process they belong to. Tasks that name the
/// same pool share its slots, and so do the calls inside a task that take a turn
/// with [`TaskCtx::turn`](crate::TaskCtx::turn).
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
#[non_exhaustive]
pub struct PoolWait {
    pub pool: String,
    /// The first of its tasks that waits.
    pub task: String,
    /// When it began to wait, in unix milliseconds.
    pub since: i64,
}

impl Store {
    /// Takes a slot of `pool` for a task of a run, or for one of its calls when
    /// `turn` is not 0. False when its limits leave no
    /// room, or when another run has waited for longer. The slot is free again after
    /// [`Store::leave_pool`], or once the lease of the run lapses.
    pub(crate) fn enter_pool(
        &mut self,
        pool: &Pool,
        run_id: &str,
        task: &str,
        turn: u32,
    ) -> Result<bool, Error> {
        let tx = self.conn.transaction()?;
        let now = now_ms();
        // Whoever asks is alive, also when a slow disk let its lease lapse.
        let taken: u32 = tx.query_row(
            "SELECT COUNT(*) FROM pool_slots JOIN active_runs USING (run_id)
             WHERE pool = ?1 AND (lease_until > ?2 OR run_id = ?3)",
            params![pool.name, now, run_id],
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
            tx.write(
                "INSERT INTO pool_slots (pool, run_id, task, turn) VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (run_id, task, turn) DO UPDATE SET pool = ?1",
                params![pool.name, run_id, task, turn],
            )?;
            tx.write(
                "DELETE FROM pool_waits WHERE pool = ?1 AND run_id = ?2",
                [&pool.name, run_id],
            )?;
            if let Some((_, every)) = pool.starts {
                tx.write(
                    "DELETE FROM pool_starts WHERE pool = ?1 AND at <= ?2",
                    params![pool.name, now - millis(every)],
                )?;
                tx.write(
                    "INSERT INTO pool_starts (pool, at) VALUES (?1, ?2)",
                    params![pool.name, now],
                )?;
            }
        } else if now - seen_at > millis(TURN) / 4 {
            tx.write(
                "INSERT INTO pool_waits (pool, run_id, task, since, seen_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (pool, run_id) DO UPDATE SET task = ?3, since = ?4, seen_at = ?5",
                params![pool.name, run_id, task, since, now],
            )?;
        }
        tx.commit()?;
        Ok(enters)
    }

    /// Frees the slots of a task and of all its calls.
    pub(crate) fn leave_pool(&self, run_id: &str, task: &str) -> Result<(), Error> {
        self.conn.write(
            "DELETE FROM pool_slots WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
        )?;
        Ok(())
    }

    fn end_turn(&self, run_id: &str, task: &str, turn: u32) -> Result<(), Error> {
        self.conn.write(
            "DELETE FROM pool_slots WHERE run_id = ?1 AND task = ?2 AND turn = ?3",
            params![run_id, task, turn],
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
    conn.write("DELETE FROM pool_slots WHERE run_id = ?1", [run_id])?;
    conn.write("DELETE FROM pool_waits WHERE run_id = ?1", [run_id])?;
    Ok(())
}

/// Takes turns in pools for the calls of one attempt, for code that runs apart from
/// its body. [`TaskCtx::turn`](crate::TaskCtx::turn) is the usual way.
#[derive(Clone)]
pub struct Turns(Arc<OfAttempt>);

struct OfAttempt {
    /// `None` for a store in memory, which has no other way in.
    store: Option<PathBuf>,
    run_id: String,
    task: String,
    /// The pool that the task itself has a slot of.
    held: Option<String>,
    /// How many turns the attempt has asked for, which numbers each one.
    asked: AtomicU32,
    /// The calls that wait for each pool, of which only the first asks the store.
    queues: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    waited: Mutex<Waited>,
    /// Cancelled once the attempt ends, for whoever still waits on a thread.
    over: CancellationToken,
}

/// The time that at least one call was waiting.
#[derive(Default)]
struct Waited {
    waiting: u32,
    since: Option<Instant>,
    before: Duration,
}

impl Turns {
    pub(crate) fn new(
        store: Option<PathBuf>,
        run_id: &str,
        task: &str,
        held: Option<&Pool>,
    ) -> Self {
        Self(Arc::new(OfAttempt {
            store,
            run_id: run_id.into(),
            task: task.into(),
            held: held.map(|pool| pool.name.clone()),
            asked: AtomicU32::new(0),
            queues: Mutex::default(),
            waited: Mutex::default(),
            over: CancellationToken::new(),
        }))
    }

    /// Waits until `pool` has room for one more call, which holds its slot until
    /// the result is dropped.
    pub async fn take(&self, pool: &Pool) -> Result<Turn, TaskError> {
        if let Some(why) = pool.unfit() {
            return Err(TaskError::fatal(why));
        }
        if self.0.held.as_ref() == Some(&pool.name) {
            return Err(TaskError::fatal(format!(
                "the task itself is in the pool `{}`, so its calls cannot take a turn of it",
                pool.name
            )));
        }
        let path = self
            .0
            .store
            .as_ref()
            .ok_or_else(|| TaskError::fatal("there is no store here to take a turn in"))?;
        let mut store = Store::open(path)?;
        let turn = self.0.asked.fetch_add(1, Ordering::Relaxed) + 1;
        let _waiting = self.start_waiting();
        let queue = Arc::clone(lock(&self.0.queues).entry(pool.name.clone()).or_default());
        let _first = queue.lock().await;
        while !store.enter_pool(pool, &self.0.run_id, &self.0.task, turn)? {
            tokio::select! {
                () = self.0.over.cancelled() => return Err(TaskError::fatal("the attempt is over")),
                () = tokio::time::sleep(ASK_AGAIN) => {}
            }
        }
        Ok(Turn {
            store,
            run_id: self.0.run_id.clone(),
            task: self.0.task.clone(),
            turn,
        })
    }

    /// Whether the attempt has asked for any turn.
    pub(crate) fn used(&self) -> bool {
        self.0.asked.load(Ordering::Relaxed) > 0
    }

    /// What `work` gives, or `None` once it has taken longer than `limit` without
    /// the time that it waited for a turn.
    pub(crate) async fn within<T>(
        &self,
        limit: Duration,
        work: impl Future<Output = T>,
    ) -> Option<T> {
        let started = Instant::now();
        let waited_before = self.waited();
        tokio::pin!(work);
        loop {
            let waited = self.waited() - waited_before;
            let left = (limit + waited).saturating_sub(started.elapsed());
            if left.is_zero() {
                return None;
            }
            if let Ok(done) = tokio::time::timeout(left, &mut work).await {
                return Some(done);
            }
        }
    }

    /// Ends the waits that are still going when the result is dropped.
    pub(crate) fn until_over(&self) -> impl Drop + use<> {
        self.0.over.clone().drop_guard()
    }

    /// How long the calls have waited so far.
    pub(crate) fn waited(&self) -> Duration {
        let waited = lock(&self.0.waited);
        waited.before + waited.since.map_or(Duration::ZERO, |since| since.elapsed())
    }

    fn start_waiting(&self) -> Waiting {
        let mut waited = lock(&self.0.waited);
        waited.waiting += 1;
        waited.since.get_or_insert_with(Instant::now);
        Waiting(Arc::clone(&self.0))
    }
}

struct Waiting(Arc<OfAttempt>);

impl Drop for Waiting {
    fn drop(&mut self) {
        let mut waited = lock(&self.0.waited);
        waited.waiting -= 1;
        if waited.waiting == 0
            && let Some(since) = waited.since.take()
        {
            waited.before += since.elapsed();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The turn of a call in a pool. Its slot is free again once this is dropped.
pub struct Turn {
    store: Store,
    run_id: String,
    task: String,
    turn: u32,
}

impl Drop for Turn {
    fn drop(&mut self) {
        // When this fails the slot is free once the attempt ends.
        if let Err(err) = self.store.end_turn(&self.run_id, &self.task, self.turn) {
            tracing::warn!(task = self.task, "could not free the slot of a pool: {err}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_time_limit_leaves_out_what_was_waited_and_nothing_else() {
        let ms = Duration::from_millis;
        let turns = Turns::new(None, "run", "task", None);
        let started = Instant::now();
        let work = async {
            // Two calls that wait together, the second one for longer.
            let (first, second) = (turns.start_waiting(), turns.start_waiting());
            tokio::time::sleep(ms(50)).await;
            drop(first);
            tokio::time::sleep(ms(100)).await;
            drop(second);
            std::future::pending::<()>().await;
        };
        assert_eq!(turns.within(ms(100), work).await, None);
        let took = started.elapsed();
        assert!((ms(250)..ms(600)).contains(&took), "{took:?}");
        // What was waited before does not make the next limit longer.
        let started = Instant::now();
        let next = turns.within(ms(20), std::future::pending::<()>());
        assert_eq!(next.await, None);
        let took = started.elapsed();
        assert!(took < ms(120), "{took:?}");
    }

    #[test]
    fn a_run_counts_its_own_slots_also_once_its_lease_lapsed() {
        let mut store = Store::open(":memory:").unwrap();
        let run = store.create_run("p", "f", &serde_json::Value::Null, None);
        let run = run.unwrap();
        // Nobody has claimed it, so it has no lease in force.
        let pool = Pool::new("api", 1);
        assert!(store.enter_pool(&pool, &run, "a", 0).unwrap());
        assert!(!store.enter_pool(&pool, &run, "b", 0).unwrap());
        store.leave_pool(&run, "a").unwrap();
        assert!(store.enter_pool(&pool, &run, "b", 0).unwrap());
    }
}
