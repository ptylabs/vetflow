//! The database under the store. The rest of the store only knows what is here, so
//! that its SQL does not depend on which database it is.

use std::fmt;
use std::ops::Deref;
use std::path::Path;
use std::time::{Duration, Instant};

#[cfg(feature = "postgres")]
use rusqlite::types::FromSqlError;
pub(crate) use rusqlite::types::Value;
use rusqlite::types::{FromSql, ValueRef};

use rusqlite::{ErrorCode, params_from_iter};

use crate::Error;
use crate::location::is_server;

pub(crate) const BUSY_TIMEOUT: Duration = Duration::from_secs(5);
/// Enough for every statement of the store, so that none is parsed twice.
const KEPT_STATEMENTS: usize = 256;

/// What the database answered instead of doing what it was asked for.
#[derive(Debug)]
pub struct StoreError(Failure);

impl StoreError {
    /// Whether it passes, because somebody else was writing for too long or the
    /// server could not be reached.
    pub fn is_busy(&self) -> bool {
        match &self.0 {
            Failure::Sqlite(err) => err.sqlite_error_code() == Some(ErrorCode::DatabaseBusy),
            #[cfg(feature = "postgres")]
            Failure::Postgres(err) => crate::postgres::is_busy(err),
            Failure::Other(_) => false,
        }
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Failure::Sqlite(err) => err.fmt(f),
            #[cfg(feature = "postgres")]
            Failure::Postgres(err) => f.write_str(&crate::postgres::describe(err)),
            Failure::Other(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match &self.0 {
            Failure::Sqlite(err) => err.source(),
            #[cfg(feature = "postgres")]
            Failure::Postgres(err) => err.source(),
            Failure::Other(_) => None,
        }
    }
}

/// The same with the types of each database, which programs that use vetflow do not see.
#[derive(Debug)]
pub(crate) enum Failure {
    Sqlite(rusqlite::Error),
    #[cfg(feature = "postgres")]
    Postgres(postgres::Error),
    Other(String),
}

impl From<rusqlite::Error> for Failure {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}

#[cfg(feature = "postgres")]
impl From<postgres::Error> for Failure {
    fn from(err: postgres::Error) -> Self {
        Self::Postgres(err)
    }
}

impl From<Failure> for Error {
    fn from(failure: Failure) -> Self {
        Self::Store(StoreError(failure))
    }
}

pub(crate) type Result<T> = std::result::Result<T, Failure>;

/// What a statement takes in the place of `?1`.
pub(crate) trait Param {
    fn value(&self) -> Result<ValueRef<'_>>;
}

impl Param for i64 {
    fn value(&self) -> Result<ValueRef<'_>> {
        Ok(ValueRef::Integer(*self))
    }
}

impl Param for u32 {
    fn value(&self) -> Result<ValueRef<'_>> {
        Ok(ValueRef::Integer((*self).into()))
    }
}

impl Param for u64 {
    fn value(&self) -> Result<ValueRef<'_>> {
        let number = i64::try_from(*self);
        let too_large = |_| Failure::Other(format!("{self} is too large for the store"));
        number.map(ValueRef::Integer).map_err(too_large)
    }
}

impl Param for bool {
    fn value(&self) -> Result<ValueRef<'_>> {
        Ok(ValueRef::Integer((*self).into()))
    }
}

impl Param for f64 {
    fn value(&self) -> Result<ValueRef<'_>> {
        Ok(ValueRef::Real(*self))
    }
}

impl Param for str {
    fn value(&self) -> Result<ValueRef<'_>> {
        Ok(ValueRef::Text(self.as_bytes()))
    }
}

impl Param for String {
    fn value(&self) -> Result<ValueRef<'_>> {
        self.as_str().value()
    }
}

impl Param for [u8] {
    fn value(&self) -> Result<ValueRef<'_>> {
        Ok(ValueRef::Blob(self))
    }
}

impl Param for Vec<u8> {
    fn value(&self) -> Result<ValueRef<'_>> {
        self.as_slice().value()
    }
}

impl<T: Param> Param for Option<T> {
    fn value(&self) -> Result<ValueRef<'_>> {
        self.as_ref().map_or(Ok(ValueRef::Null), Param::value)
    }
}

impl<T: Param + ?Sized> Param for &T {
    fn value(&self) -> Result<ValueRef<'_>> {
        (*self).value()
    }
}

/// The values of `?1`, `?2` and the rest, as an array or with `params!`.
pub(crate) trait Params {
    fn values(&self) -> Result<Vec<ValueRef<'_>>>;
}

impl<T: Param, const N: usize> Params for [T; N] {
    fn values(&self) -> Result<Vec<ValueRef<'_>>> {
        self.iter().map(Param::value).collect()
    }
}

impl Params for &[&dyn Param] {
    fn values(&self) -> Result<Vec<ValueRef<'_>>> {
        self.iter().map(|param| param.value()).collect()
    }
}

/// The values of a statement when they are of several types.
macro_rules! params {
    ($($value:expr),* $(,)?) => {
        &[$(&$value as &dyn $crate::sql::Param),*] as &[&dyn $crate::sql::Param]
    };
}
pub(crate) use params;

/// One row of an answer.
pub(crate) struct Row(pub Vec<Value>);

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
    pub fn unlike(&self, i: usize, why: impl std::error::Error + Send + Sync + 'static) -> Failure {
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
        match self {
            Err(Failure::Sqlite(rusqlite::Error::QueryReturnedNoRows)) => Ok(None),
            found => found.map(Some),
        }
    }
}

pub(crate) enum Connection {
    Sqlite(rusqlite::Connection),
    #[cfg(feature = "postgres")]
    Postgres(crate::postgres::Server),
}

impl Connection {
    /// Opens or creates the store. Nothing in a file changes until [`Self::set_up`].
    pub fn open(location: &Path) -> Result<Self> {
        if is_server(location) {
            return Self::connect(location);
        }
        let sqlite = rusqlite::Connection::open(location)?;
        sqlite.busy_timeout(BUSY_TIMEOUT)?;
        sqlite.set_prepared_statement_cache_capacity(KEPT_STATEMENTS);
        Ok(Self::Sqlite(sqlite))
    }

    #[cfg(feature = "postgres")]
    fn connect(location: &Path) -> Result<Self> {
        let location = location
            .to_str()
            .ok_or_else(|| Failure::Other("the location of the store is not text".into()))?;
        crate::postgres::Server::connect(location).map(Self::Postgres)
    }

    #[cfg(not(feature = "postgres"))]
    fn connect(_: &Path) -> Result<Self> {
        Err(Failure::Other(
            "this vetflow was built without the `postgres` feature".into(),
        ))
    }

    /// Prepares a store of this format for several processes at once.
    pub fn set_up(&self) -> Result<()> {
        match self {
            Self::Sqlite(sqlite) => {
                enable_wal(sqlite)?;
                Ok(sqlite.pragma_update(None, "foreign_keys", true)?)
            }
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => Ok(()),
        }
    }

    pub fn create_tables(&self, schema: &str) -> Result<()> {
        match self {
            Self::Sqlite(sqlite) => Ok(sqlite.execute_batch(schema)?),
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.create_tables(schema),
        }
    }

    pub fn has_tables(&self) -> Result<bool> {
        match self {
            Self::Sqlite(sqlite) => Ok(sqlite.query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table')",
                [],
                |row| row.get(0),
            )?),
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.has_tables(),
        }
    }

    /// The format of the store, 0 for a new one.
    pub fn format(&self) -> Result<u32> {
        match self {
            Self::Sqlite(sqlite) => {
                Ok(sqlite.pragma_query_value(None, "user_version", |row| row.get(0))?)
            }
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.format(),
        }
    }

    pub fn set_format(&self, format: u32) -> Result<()> {
        match self {
            Self::Sqlite(sqlite) => Ok(sqlite.pragma_update(None, "user_version", format)?),
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.set_format(format),
        }
    }

    /// Changes rows and says how many.
    pub fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        match self {
            Self::Sqlite(sqlite) => {
                let mut statement = sqlite.prepare_cached(sql)?;
                Ok(statement.execute(params_from_iter(params.values()?))?)
            }
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.execute(sql, owned(&params)?),
        }
    }

    /// Runs several statements that take no values.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        match self {
            Self::Sqlite(sqlite) => Ok(sqlite.execute_batch(sql)?),
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.execute_batch(sql),
        }
    }

    fn rows(&self, sql: &str, params: &impl Params) -> Result<Vec<Row>> {
        match self {
            Self::Sqlite(sqlite) => {
                let mut statement = sqlite.prepare_cached(sql)?;
                let rows = statement.query_map(params_from_iter(params.values()?), Row::read)?;
                Ok(rows.collect::<rusqlite::Result<_>>()?)
            }
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.rows(sql, owned(params)?),
        }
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

    /// Starts to write. A transaction of SQLite that reads and then writes fails at
    /// once, without the busy timeout, when somebody else is writing. So this one takes
    /// its turn to write from its start.
    pub fn transaction(&self) -> Result<Transaction<'_>> {
        match self {
            Self::Sqlite(sqlite) => sqlite.execute_batch("BEGIN IMMEDIATE")?,
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.begin_writing()?,
        }
        Ok(Transaction::of(self))
    }

    /// Reads several things as they were at one moment, while others write.
    pub fn read_transaction(&self) -> Result<Transaction<'_>> {
        match self {
            Self::Sqlite(sqlite) => sqlite.execute_batch("BEGIN DEFERRED")?,
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.begin_reading()?,
        }
        Ok(Transaction::of(self))
    }

    fn commit(&self) -> Result<()> {
        match self {
            Self::Sqlite(sqlite) => Ok(sqlite.execute_batch("COMMIT")?),
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.commit(),
        }
    }

    fn roll_back(&self) -> Result<()> {
        match self {
            Self::Sqlite(sqlite) => Ok(sqlite.execute_batch("ROLLBACK")?),
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.roll_back(),
        }
    }

    /// Runs `delete`, and then leaves nothing of what it deleted in the store.
    /// Limit: in a file, when another connection is reading at that moment, it stays
    /// in the write-ahead log until a later checkpoint. The write-ahead log and the
    /// backups of a Postgres server are out of reach from here.
    pub fn for_good<T, E: From<Failure>>(
        &self,
        delete: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        self.overwrite_deleted(true)?;
        let deleted = delete();
        self.overwrite_deleted(false)?;
        let deleted = deleted?;
        match self {
            Self::Sqlite(sqlite) => sqlite
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
                .map_err(Failure::from)?,
            #[cfg(feature = "postgres")]
            Self::Postgres(server) => server.forget_deleted()?,
        }
        Ok(deleted)
    }

    fn overwrite_deleted(&self, on: bool) -> Result<()> {
        match self {
            Self::Sqlite(sqlite) => Ok(sqlite.pragma_update(None, "secure_delete", on)?),
            #[cfg(feature = "postgres")]
            Self::Postgres(_) => Ok(()),
        }
    }
}

/// Switches a file to WAL. On a new one SQLite reports `database is locked` at once
/// when another connection switches it too, so this retries for as long as the busy
/// timeout would wait.
fn enable_wal(sqlite: &rusqlite::Connection) -> Result<()> {
    let deadline = Instant::now() + BUSY_TIMEOUT;
    loop {
        let switched = sqlite.pragma_update(None, "journal_mode", "wal");
        match switched {
            Err(err)
                if err.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
                    && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            switched => return Ok(switched?),
        }
    }
}

/// The values of a statement, to send them to another thread.
#[cfg(feature = "postgres")]
fn owned(params: &impl Params) -> Result<Vec<Value>> {
    let owned = |value: ValueRef<'_>| value.try_into();
    let owned = params.values()?.into_iter().map(owned);
    owned
        .collect::<std::result::Result<_, FromSqlError>>()
        .map_err(|err| Failure::Other(err.to_string()))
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

impl<'c> Transaction<'c> {
    fn of(connection: &'c Connection) -> Self {
        Self {
            connection,
            open: true,
        }
    }

    pub fn commit(mut self) -> Result<()> {
        self.connection.commit()?;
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
            // It may be undone already, after an error such as a full disk.
            let _ = self.connection.roll_back();
        }
    }
}
