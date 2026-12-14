//! The store's on-disk format.
//!
//! A store file holds one format, written whole from `schema.sql` when the
//! file is created, and its number is kept in SQLite's `user_version` header
//! field. A store of another format is refused and never changed, so no
//! upgrade ever rewrites data. Instead, the default store's file name carries
//! the format, as in `store-v1.db`, and a vetflow with a new format starts a
//! new file next to the old one, which the older vetflow keeps using.

use rusqlite::{Connection, TransactionBehavior};

use crate::Error;

const SCHEMA: &str = include_str!("schema.sql");

/// The format of the stores this build creates and opens. Raise it whenever
/// `schema.sql` changes.
pub const STORE_FORMAT: u32 = 1;

/// Writes the schema into a new store, or checks that an existing one has
/// this build's format. Several processes may create a store at the same
/// moment, so the check and the creation happen in one write transaction, and
/// whoever comes second finds the store ready.
pub(crate) fn prepare(conn: &mut Connection) -> Result<(), Error> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let found: u32 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if found == STORE_FORMAT {
        return Ok(());
    }
    let tables: u32 = tx.query_row(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table'",
        [],
        |r| r.get(0),
    )?;
    if found != 0 || tables != 0 {
        // vetflow 0.0.0 wrote stores with tables and no format number.
        return Err(Error::StoreFormat {
            found,
            expected: STORE_FORMAT,
        });
    }
    tx.execute_batch(SCHEMA)?;
    tx.pragma_update(None, "user_version", STORE_FORMAT)?;
    tx.commit()?;
    Ok(())
}
