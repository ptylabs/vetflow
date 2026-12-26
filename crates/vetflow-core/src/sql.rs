//! The database under the store. The rest of the store only knows what is here, so
//! that its SQL does not depend on which database it is.

use std::fmt;
use std::ops::Deref;
use std::path::Path;
use std::time::{Duration, Instant};

pub(crate) use rusqlite::params;
pub(crate) use rusqlite::types::Value;
use rusqlite::types::{FromSql, ToSql, ValueRef};
use rusqlite::{ErrorCode, OptionalExtension as _};

const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// Enough for every statement of the store, so that none is parsed twice.
const KEPT_STATEMENTS: usize = 256;

/// What the database answered instead of doing what it was asked for.
#[derive(Debug)]
pub struct StoreError(rusqlite::Error);

impl StoreError {
    /// Whether somebody else was writing for too long, which passes.
    pub fn is_busy(&self) -> bool {
        self.0.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(err: rusqlite::Error) -> Self {
        Self(err)
    }
}

pub(crate) type Result<T> = std::result::Result<T, StoreError>;

/// The values of `?1`, `?2` and the rest, as an array or with `params!`.
pub(crate) trait Params {
    fn values(&self) -> Vec<&dyn ToSql>;
}

impl<T: ToSql, const N: usize> Params for [T; N] {
    fn values(&self) -> Vec<&dyn ToSql> {
        self.iter().map(|value| value as &dyn ToSql).collect()
    }
}

impl Params for &[&dyn ToSql] {
    fn values(&self) -> Vec<&dyn ToSql> {
        self.to_vec()
    }
}

/// One row of an answer.
pub(crate) struct Row(Vec<Value>);

impl Row {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        let columns = row.as_ref().column_count();
        let value = |i| {
            Ok(match row.get_ref(i)? {
                // Whoever changed the file may have left bytes that are not text.
                ValueRef::Text(bytes) => match std::str::from_utf8(bytes) {
                    Ok(text) => Value::Text(text.to_owned()),
                    Err(_) => Value::Blob(bytes.to_owned()),
                },
                _ => row.get(i)?,
            })
        };
        (0..columns)
            .map(value)
            .collect::<rusqlite::Result<_>>()
            .map(Self)
    }

    pub fn get<T: FromSql>(&self, i: usize) -> Result<T> {
        let value = self
            .0
            .get(i)
            .ok_or(rusqlite::Error::InvalidColumnIndex(i))?;
        T::column_result(value.into()).map_err(|err| self.unlike(i, err))
    }

    /// The error of a column that does not hold what it should.
    pub fn unlike(
        &self,
        i: usize,
        why: impl std::error::Error + Send + Sync + 'static,
    ) -> StoreError {
        let kind = self
            .0
            .get(i)
            .map_or(rusqlite::types::Type::Null, Value::data_type);
        rusqlite::Error::FromSqlConversionFailure(i, kind, Box::new(why)).into()
    }
}

/// The rows of an answer, in order.
pub(crate) struct Rows(std::vec::IntoIter<Row>);

impl Rows {
    pub fn next(&mut self) -> Result<Option<Row>> {
        Ok(self.0.next())
    }
}

/// `None` for the error of a query that found nothing.
pub(crate) trait Optional<T> {
    fn optional(self) -> Result<Option<T>>;
}

impl<T> Optional<T> for Result<T> {
    fn optional(self) -> Result<Option<T>> {
        Ok(self.map_err(|err| err.0).optional()?)
    }
}

pub(crate) struct Connection {
    sqlite: rusqlite::Connection,
}

impl Connection {
    /// Opens or creates the file. Nothing in it changes until [`Self::set_up`].
    pub fn open(path: &Path) -> Result<Self> {
        let sqlite = rusqlite::Connection::open(path)?;
        sqlite.busy_timeout(BUSY_TIMEOUT)?;
        sqlite.set_prepared_statement_cache_capacity(KEPT_STATEMENTS);
        Ok(Self { sqlite })
    }

    /// Prepares a store of this format for several processes at once.
    pub fn set_up(&self) -> Result<()> {
        self.enable_wal()?;
        Ok(self.sqlite.pragma_update(None, "foreign_keys", true)?)
    }

    /// Switches the store to WAL. On a new file SQLite reports `database is locked`
    /// at once when another connection switches it too, so this retries for as
    /// long as the busy timeout would wait.
    fn enable_wal(&self) -> Result<()> {
        let deadline = Instant::now() + BUSY_TIMEOUT;
        loop {
            let switched = self.sqlite.pragma_update(None, "journal_mode", "wal");
            match switched.map_err(StoreError::from) {
                Err(err) if err.is_busy() && Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                switched => return switched,
            }
        }
    }

    /// The format of the store, 0 for a new one.
    pub fn format(&self) -> Result<u32> {
        Ok(self
            .sqlite
            .pragma_query_value(None, "user_version", |row| row.get(0))?)
    }

    pub fn set_format(&self, format: u32) -> Result<()> {
        Ok(self.sqlite.pragma_update(None, "user_version", format)?)
    }

    /// Changes rows and says how many.
    pub fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        let mut statement = self.sqlite.prepare_cached(sql)?;
        Ok(statement.execute(&*params.values())?)
    }

    /// Runs several statements that take no values.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        Ok(self.sqlite.execute_batch(sql)?)
    }

    fn rows(&self, sql: &str, params: &impl Params) -> Result<Vec<Row>> {
        let mut statement = self.sqlite.prepare_cached(sql)?;
        let rows = statement.query_map(&*params.values(), Row::read)?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    /// The first row of the answer. See [`Optional`] for when there may be none.
    pub fn query_row<T>(
        &self,
        sql: &str,
        params: impl Params,
        read: impl FnOnce(&Row) -> Result<T>,
    ) -> Result<T> {
        let rows = self.rows(sql, &params)?;
        read(rows.first().ok_or(rusqlite::Error::QueryReturnedNoRows)?)
    }

    pub fn prepare<'c>(&'c self, sql: &str) -> Result<Statement<'c>> {
        Ok(Statement {
            connection: self,
            sql: sql.to_owned(),
        })
    }

    /// Starts to write. A transaction that reads and then writes fails at once,
    /// without the busy timeout, when somebody else is writing. So this one takes its
    /// turn to write from its start.
    pub fn transaction(&self) -> Result<Transaction<'_>> {
        self.begin("BEGIN IMMEDIATE")
    }

    /// Reads several things as they were at one moment, while others write.
    pub fn read_transaction(&self) -> Result<Transaction<'_>> {
        self.begin("BEGIN DEFERRED")
    }

    fn begin(&self, sql: &str) -> Result<Transaction<'_>> {
        self.sqlite.execute_batch(sql)?;
        Ok(Transaction {
            connection: self,
            open: true,
        })
    }

    /// Runs `delete`, and then leaves nothing of what it deleted in the file.
    /// Limit: when another connection is reading at that moment, it stays in the
    /// write-ahead log until a later checkpoint.
    pub fn for_good<T, E: From<StoreError>>(
        &self,
        delete: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let overwrite = |on: bool| {
            let set = self.sqlite.pragma_update(None, "secure_delete", on);
            set.map_err(|err| E::from(err.into()))
        };
        overwrite(true)?;
        let deleted = delete();
        overwrite(false)?;
        let deleted = deleted?;
        let emptied = self
            .sqlite
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
        emptied.map_err(|err| E::from(err.into()))?;
        Ok(deleted)
    }
}

pub(crate) struct Statement<'c> {
    connection: &'c Connection,
    sql: String,
}

impl Statement<'_> {
    pub fn execute(&mut self, params: impl Params) -> Result<usize> {
        self.connection.execute(&self.sql, params)
    }

    pub fn query(&mut self, params: impl Params) -> Result<Rows> {
        Ok(Rows(self.connection.rows(&self.sql, &params)?.into_iter()))
    }

    pub fn query_map<T>(
        &mut self,
        params: impl Params,
        read: impl FnMut(&Row) -> Result<T>,
    ) -> Result<std::vec::IntoIter<Result<T>>> {
        let rows = self.connection.rows(&self.sql, &params)?;
        let read: Vec<Result<T>> = rows.iter().map(read).collect();
        Ok(read.into_iter())
    }
}

/// Undone unless it is committed.
pub(crate) struct Transaction<'c> {
    connection: &'c Connection,
    open: bool,
}

impl Transaction<'_> {
    pub fn commit(mut self) -> Result<()> {
        self.execute_batch("COMMIT")?;
        self.open = false;
        Ok(())
    }
}

impl Deref for Transaction<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.connection
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if self.open {
            // SQLite may have undone it already, after an error such as a full disk.
            let _ = self.execute_batch("ROLLBACK");
        }
    }
}
