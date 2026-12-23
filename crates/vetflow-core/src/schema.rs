//! The store's on-disk format, created from `schema.sql` and numbered in `user_version`.

use rusqlite::{Connection, TransactionBehavior};

use crate::Error;

const SCHEMA: &str = include_str!("schema.sql");

/// Raise it whenever `schema.sql` changes.
pub const STORE_FORMAT: u32 = 6;

/// Creates the schema or checks the format in one write transaction, so
/// processes that open a new store at the same time agree on it.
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
