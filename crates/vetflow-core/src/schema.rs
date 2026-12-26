//! The store's on-disk format, created from `schema.sql`. Its number is in
//! `user_version`, or in a table of its own in Postgres.

use crate::Error;
use crate::sql::Connection;

const SCHEMA: &str = include_str!("schema.sql");

/// Raise it whenever `schema.sql` changes.
pub const STORE_FORMAT: u32 = 8;

/// Creates the schema or checks the format in one write transaction, so
/// processes that open a new store at the same time agree on it.
pub(crate) fn prepare(conn: &Connection) -> Result<(), Error> {
    let tx = conn.transaction()?;
    let found: u32 = tx.format()?;
    if found == STORE_FORMAT {
        return Ok(());
    }
    if found != 0 || tx.has_tables()? {
        // vetflow 0.0.0 wrote stores with tables and no format number.
        return Err(Error::StoreFormat {
            found,
            expected: STORE_FORMAT,
        });
    }
    tx.create_tables(SCHEMA)?;
    tx.set_format(STORE_FORMAT)?;
    tx.commit()?;
    Ok(())
}
