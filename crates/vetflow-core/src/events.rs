//! Named events that something outside of vetflow sends, for the schedules made
//! with [`Schedule::on_event`](crate::Schedule::on_event).

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;

use crate::keys::Key;
use crate::store::{now_ms, too_deep};
use crate::{Error, Store};

/// What the data of an event is sealed for.
const DATA_CONTEXT: &[u8] = b"vetflow event";

/// An event as the store holds it.
pub(crate) struct Event {
    /// The order they were sent in.
    pub seq: i64,
    pub data: Value,
    /// When it was sent, in Unix milliseconds.
    pub at: i64,
}

impl Store {
    /// Sends the event `name` to the flows of a project, and returns its number in
    /// the store. It stays there until [`Store::prune`] deletes it, so a daemon
    /// that is not running receives it when it starts.
    pub fn send_event(
        &mut self,
        project: &str,
        name: &str,
        data: &Value,
        actor: &str,
    ) -> Result<i64, Error> {
        if name.is_empty() {
            return Err(Error::InvalidEvent("without a name".into()));
        }
        if too_deep(data) {
            return Err(Error::TooDeep(format!("the data of the event {name}")));
        }
        let sealed = self
            .events_key()?
            .seal(data.to_string().as_bytes(), DATA_CONTEXT)?;
        self.conn.execute(
            "INSERT INTO events (project, name, data, actor, at) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![project, name, sealed, format!("user:{actor}"), now_ms()],
        )?;
        Ok(self.conn.last_insert_rowid())
    }

    /// The first event of that name after those that the trigger has received.
    pub(crate) fn next_event(
        &self,
        [project, flow, trigger]: [&str; 3],
        name: &str,
    ) -> Result<Option<Event>, Error> {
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
        let data = self.events_key()?.open(&sealed, DATA_CONTEXT)?;
        Ok(Some(Event {
            seq,
            data: serde_json::from_slice(&data)?,
            at,
        }))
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

/// Notes that an event started a run, so that shredding the run deletes its data.
pub(crate) fn note_run(conn: &Connection, event: i64, run_id: &str) -> Result<(), Error> {
    conn.execute(
        "INSERT INTO event_runs (event, run_id) VALUES (?1, ?2)",
        params![event, run_id],
    )?;
    Ok(())
}

/// Deletes the event that started a run, whose data the run's params hold too. A
/// flow that had not received it yet no longer does.
pub(crate) fn delete_of_run(conn: &Connection, run_id: &str) -> Result<(), Error> {
    conn.execute(
        "DELETE FROM events WHERE seq IN (SELECT event FROM event_runs WHERE run_id = ?1)",
        [run_id],
    )?;
    Ok(())
}
