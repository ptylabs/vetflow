//! Named events that something outside of vetflow sends. They start the runs of a
//! [`Schedule::on_event`](crate::Schedule::on_event), and a task can wait for one.

use std::time::Duration;

use crate::sql::{Connection, Optional, params};
use serde_json::Value;

use crate::keys::Key;
use crate::store::{ensure_owner, millis, now_ms, too_deep};
use crate::{Error, Store};

/// What the data of an event is sealed for.
const DATA_CONTEXT: &[u8] = b"vetflow event";

/// Something that happened outside of vetflow, for [`Store::send_event`].
///
/// ```
/// # use serde_json::json;
/// # use vetflow_core::Event;
/// let paid = Event::new("payment").key("order-1204").data(json!({ "total": 80.5 }));
/// ```
#[derive(Debug, Clone)]
pub struct Event {
    name: String,
    key: Option<String>,
    data: Value,
}

impl Event {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            key: None,
            data: Value::Null,
        }
    }

    /// What it is about, such as the number of an order, so that only the runs
    /// about the same receive it with [`WaitFor::key`].
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// What the runs that receive it get.
    pub fn data(mut self, data: Value) -> Self {
        self.data = data;
        self
    }
}

/// An event that a task waits for, for [`Task::wait_for`](crate::Task::wait_for).
#[derive(Debug, Clone)]
pub struct WaitFor {
    pub(crate) event: String,
    pub(crate) key: Option<String>,
    pub(crate) within: Option<Duration>,
}

impl WaitFor {
    /// The first event of this name that is sent since the run was created, or
    /// since the event that started it.
    pub fn event(name: impl Into<String>) -> Self {
        Self {
            event: name.into(),
            key: None,
            within: None,
        }
    }

    /// Only one whose key is the value of `input`, which is a task that this one runs
    /// after or a param of the run.
    pub fn key(mut self, input: impl Into<String>) -> Self {
        self.key = Some(input.into());
        self
    }

    /// Fails the task when none is sent in this time since it begins to wait, also
    /// when no process is running then.
    pub fn within(mut self, limit: Duration) -> Self {
        self.within = Some(limit);
        self
    }
}

/// An event as the store holds it.
pub(crate) struct Received {
    /// The order they were sent in.
    pub seq: i64,
    pub data: Value,
    /// When it was sent, in Unix milliseconds.
    pub at: i64,
}

/// What a task that waits for an event has got.
#[derive(Debug, PartialEq)]
pub(crate) enum Heard {
    Event(Value),
    /// The time to wait has passed.
    Nothing,
    /// Not yet, and until when it waits, in Unix milliseconds.
    Waiting(Option<i64>),
}

/// Finds the event for a row `w` of `event_waits` of a run `r`. Another task of the
/// run may have received an event, or the run may have started with it.
const FOR_WAIT: &str = "SELECT MIN(e.seq) FROM events e
    WHERE e.project = r.project AND e.name = w.name AND e.at >= w.since
      AND (w.key IS NULL OR e.key = w.key) AND (w.until IS NULL OR e.at <= w.until)
      AND NOT EXISTS (SELECT 1 FROM event_runs er WHERE er.event = e.seq AND er.run_id = w.run_id)";

/// Whether the wait `w` of a run `r` is over by the time `?1`.
pub(crate) fn wait_is_over() -> String {
    format!("w.over = 0 AND (w.until < ?1 OR ({FOR_WAIT}) IS NOT NULL)")
}

impl Store {
    /// Sends an event to the flows of a project, and returns its number in the
    /// store. It stays there until [`Store::prune`] deletes it, so a daemon that is
    /// not running receives it when it starts. `actor` is who sends it.
    pub fn send_event(&mut self, project: &str, event: &Event, actor: &str) -> Result<i64, Error> {
        let Event { name, key, data } = event;
        if name.is_empty() {
            return Err(Error::InvalidEvent("without a name".into()));
        }
        if too_deep(data) {
            return Err(Error::TooDeep(format!("the data of the event {name}")));
        }
        let sealed = self
            .events_key()?
            .seal(data.to_string().as_bytes(), DATA_CONTEXT)?;
        let key = key.as_ref().map(|key| self.hash_of_key(key)).transpose()?;
        Ok(self.conn.query_row(
            "INSERT INTO events (project, name, key, data, actor, at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6) RETURNING seq",
            params![
                project,
                name,
                key,
                sealed,
                format!("user:{actor}"),
                now_ms()
            ],
            |r| r.get(0),
        )?)
    }

    /// The key of an event as the store has it, which does not show it.
    fn hash_of_key(&self, key: &str) -> Result<String, Error> {
        // The key of the hash exists from the first time the master is asked for.
        self.master()?;
        let hash = blake3::keyed_hash(self.id_key()?.as_bytes(), key.as_bytes());
        Ok(hash.to_hex().to_string())
    }

    /// What a task has got of the event it waits for, which it begins to do with the
    /// first call. `key` is the one of the event, if it has to have one.
    pub(crate) fn hear(
        &mut self,
        [run_id, task, owner]: [&str; 3],
        wait: &WaitFor,
        key: Option<&str>,
    ) -> Result<Heard, Error> {
        let key = key.map(|key| self.hash_of_key(key)).transpose()?;
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, run_id, owner)?;
        let now = now_ms();
        let until = wait.within.map(|within| now.saturating_add(millis(within)));
        tx.execute(
            "INSERT INTO event_waits (run_id, task, name, key, since, until)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT DO NOTHING",
            params![
                run_id,
                task,
                wait.event,
                key,
                waits_since(&tx, run_id)?,
                until
            ],
        )?;
        tx.execute(
            &format!(
                "UPDATE event_waits AS w SET event = (SELECT ({FOR_WAIT}) FROM runs r WHERE r.id = w.run_id)
                 WHERE w.run_id = ?1 AND w.task = ?2 AND w.over = 0"
            ),
            [run_id, task],
        )?;
        tx.execute(
            "UPDATE event_waits SET over = 1
             WHERE run_id = ?1 AND task = ?2 AND over = 0 AND (event IS NOT NULL OR until < ?3)",
            params![run_id, task, now],
        )?;
        let (event, over, until): (Option<i64>, bool, Option<i64>) = tx.query_row(
            "SELECT event, over, until FROM event_waits WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let Some(event) = event else {
            tx.commit()?;
            return Ok(if over {
                Heard::Nothing
            } else {
                Heard::Waiting(until)
            });
        };
        note_run(&tx, event, run_id)?;
        let sealed: Vec<u8> =
            tx.query_row("SELECT data FROM events WHERE seq = ?1", [event], |r| {
                r.get(0)
            })?;
        tx.commit()?;
        Ok(Heard::Event(self.open_data(&sealed)?))
    }

    /// Whether the event that a task waits for has come, or can no longer come.
    pub(crate) fn has_heard(&self, run_id: &str, task: &str) -> Result<bool, Error> {
        let over = wait_is_over();
        Ok(self.conn.query_row(
            &format!(
                "SELECT EXISTS (SELECT 1 FROM event_waits w JOIN runs r ON r.id = w.run_id
                                WHERE w.run_id = ?2 AND w.task = ?3 AND {over})"
            ),
            params![now_ms(), run_id, task],
            |r| r.get(0),
        )?)
    }

    /// Forgets what a task waited for, because it was cancelled or because it has to
    /// wait for another event.
    pub(crate) fn forget_wait(&self, run_id: &str, task: &str) -> Result<(), Error> {
        self.conn.execute(
            "DELETE FROM event_waits WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
        )?;
        Ok(())
    }

    /// The first event of that name after those that the trigger has received.
    pub(crate) fn next_event(
        &self,
        [project, flow, trigger]: [&str; 3],
        name: &str,
    ) -> Result<Option<Received>, Error> {
        let found: Option<(i64, Vec<u8>, i64)> = self
            .conn
            .query_row(
                "SELECT seq, data, at FROM events
                 WHERE project = ?1 AND name = ?4 AND seq >
                       (SELECT seen_event FROM triggers
                        WHERE project = ?1 AND flow = ?2 AND name = ?3 AND ended_at IS NULL)
                 ORDER BY seq LIMIT 1",
                [project, flow, trigger, name],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((seq, sealed, at)) = found else {
            return Ok(None);
        };
        Ok(Some(Received {
            seq,
            data: self.open_data(&sealed)?,
            at,
        }))
    }

    fn open_data(&self, sealed: &[u8]) -> Result<Value, Error> {
        let data = self.events_key()?.open(sealed, DATA_CONTEXT)?;
        Ok(serde_json::from_slice(&data)?)
    }

    /// The key of the events of this store. It comes from one that the master key
    /// seals, so changing the master key leaves the events readable.
    fn events_key(&self) -> Result<Key, Error> {
        // The key it comes from exists from the first time the master is asked for.
        self.master()?;
        let key = blake3::derive_key("vetflow 2026-12-26 events", self.id_key()?.as_bytes());
        Key::from_slice(&key)
    }
}

/// Since when events count for a run. That is when it was created, or the event that
/// started it if that came before, since what followed may have come too. A replay
/// receives the same ones as its run.
fn waits_since(conn: &Connection, run_id: &str) -> Result<i64, Error> {
    Ok(conn.query_row(
        "WITH RECURSIVE origins(id) AS (
             SELECT id FROM runs WHERE id = ?1
             UNION SELECT r.replay_of FROM runs r JOIN origins o ON o.id = r.id
                   WHERE r.replay_of IS NOT NULL)
         SELECT MIN(CASE WHEN e.at < r.created_at THEN e.at ELSE r.created_at END)
         FROM runs r JOIN origins o ON o.id = r.id
         LEFT JOIN event_runs er ON er.run_id = r.id LEFT JOIN events e ON e.seq = er.event",
        [run_id],
        |r| r.get(0),
    )?)
}

/// Notes that a run received an event, so that shredding the run deletes its data.
pub(crate) fn note_run(conn: &Connection, event: i64, run_id: &str) -> Result<(), Error> {
    conn.execute(
        "INSERT INTO event_runs (event, run_id) VALUES (?1, ?2) ON CONFLICT DO NOTHING",
        params![event, run_id],
    )?;
    Ok(())
}

/// Deletes the events that a run received, whose data its content has too. A flow that
/// had not received one of them yet no longer does.
pub(crate) fn delete_of_run(conn: &Connection, run_id: &str) -> Result<(), Error> {
    conn.execute(
        "DELETE FROM events WHERE seq IN (SELECT event FROM event_runs WHERE run_id = ?1)",
        [run_id],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_process_that_takes_over_a_run_gets_the_event_the_last_one_got() {
        let mut store = Store::open(":memory:").unwrap();
        let run = store.create_run("p", "f", &json!({}), None).unwrap();
        for data in [1, 2] {
            let event = Event::new("paid").data(json!(data));
            store.send_event("p", &event, "bank").unwrap();
        }
        let mut hear = |owner: &str, lease| {
            assert!(store.claim_run(&run, owner, lease).unwrap());
            store.hear([&run, "wait", owner], &WaitFor::event("paid"), None)
        };
        let first = hear("a", Duration::ZERO).unwrap();
        assert_eq!(first, Heard::Event(json!(1)));
        assert_eq!(hear("b", Duration::from_secs(60)).unwrap(), first);
        // The first one no longer has the run.
        let late = store.hear([&run, "wait", "a"], &WaitFor::event("paid"), None);
        assert!(matches!(late, Err(Error::LeaseLost(_))), "{late:?}");
    }
}
