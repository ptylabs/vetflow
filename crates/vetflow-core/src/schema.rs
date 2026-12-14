//! The store's on-disk format and how an older store is brought up to date.
//!
//! Each file in `migrations/` moves the store one version forward, and the
//! version a store is at is kept in SQLite's `user_version` header field.
//! Opening a store applies the migrations it is missing, so a store written
//! by an earlier vetflow keeps working after an upgrade. A store written by
//! a later vetflow is refused, since this version cannot know its format.

use rusqlite::{Connection, TransactionBehavior};

use crate::Error;

/// Migration `n` (counting from 1) turns a version `n - 1` store into a
/// version `n` store. Stores from vetflow 0.0.0 carry no version, so they
/// read as version 0 and the first migration finds all its tables there.
const MIGRATIONS: &[&str] = &[
    include_str!("migrations/0001_initial.sql"),
    include_str!("migrations/0002_projects.sql"),
    include_str!("migrations/0003_registered_projects.sql"),
    include_str!("migrations/0004_supervisor.sql"),
];

/// The version of a store this build creates and writes.
pub const STORE_VERSION: u32 = MIGRATIONS.len() as u32;

/// Brings the store behind `conn` to [`STORE_VERSION`]. Several processes
/// may open a new store at the same moment, so the version is read and the
/// migrations applied inside one write transaction, and whoever comes second
/// finds the work done.
pub(crate) fn migrate(conn: &mut Connection) -> Result<(), Error> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let found: u32 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if found > STORE_VERSION {
        return Err(Error::StoreTooNew {
            found,
            supported: STORE_VERSION,
        });
    }
    for sql in &MIGRATIONS[found as usize..] {
        tx.execute_batch(sql)?;
    }
    tx.pragma_update(None, "user_version", STORE_VERSION)?;
    tx.commit()?;
    Ok(())
}
