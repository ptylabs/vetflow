//! The database under the store. The rest of the store only knows what is here, so
//! that its SQL does not depend on which database it is.

use std::cell::{Cell, RefCell};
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
    Postgres(tokio_postgres::Error),
    Other(String),
}

impl From<rusqlite::Error> for Failure {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sqlite(err)
    }
}

#[cfg(feature = "postgres")]
impl From<tokio_postgres::Error> for Failure {
    fn from(err: tokio_postgres::Error) -> Self {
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

impl Param for Value {
    fn value(&self) -> Result<ValueRef<'_>> {
        Ok(self.into())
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

pub(crate) struct Connection {
    database: Database,
    /// How many transactions are open, each inside the one before.
    depth: Cell<u32>,
    /// Whether a transaction inside the open one was rolled back.
    part_failed: Cell<bool>,
    /// How many transactions there have been, so that what was read in one can be told
    /// from what was read before.
    count: Cell<u64>,
    /// What was found true last, and the transaction it was found in.
    known: RefCell<Option<(u64, String)>>,
}

enum Database {
    Sqlite(rusqlite::Connection),
    #[cfg(feature = "postgres")]
    Postgres(crate::postgres::Server),
}

impl Connection {
    fn to(database: Database) -> Self {
        Self {
            database,
            depth: Cell::new(0),
            part_failed: Cell::new(false),
            count: Cell::new(0),
            known: RefCell::new(None),
        }
    }

    /// Opens or creates the store. Nothing in a file changes until [`Self::set_up`].
    pub fn open(location: &Path) -> Result<Self> {
        if is_server(location) {
            return Self::connect(location);
        }
        let sqlite = rusqlite::Connection::open(location)?;
        sqlite.busy_timeout(BUSY_TIMEOUT)?;
        sqlite.set_prepared_statement_cache_capacity(KEPT_STATEMENTS);
        Ok(Self::to(Database::Sqlite(sqlite)))
    }

    #[cfg(feature = "postgres")]
    fn connect(location: &Path) -> Result<Self> {
        let location = location
            .to_str()
            .ok_or_else(|| Failure::Other("the location of the store is not text".into()))?;
        let server = crate::postgres::Server::connect(location)?;
        Ok(Self::to(Database::Postgres(server)))
    }

    #[cfg(not(feature = "postgres"))]
    fn connect(_: &Path) -> Result<Self> {
        Err(Failure::Other(
            "this vetflow was built without the `postgres` feature".into(),
        ))
    }

    /// Prepares a store of this format for several processes at once.
    pub fn set_up(&self) -> Result<()> {
        match &self.database {
            Database::Sqlite(sqlite) => {
                enable_wal(sqlite)?;
                Ok(sqlite.pragma_update(None, "foreign_keys", true)?)
            }
            #[cfg(feature = "postgres")]
            Database::Postgres(_) => Ok(()),
        }
    }

    pub fn create_tables(&self, schema: &str) -> Result<()> {
        match &self.database {
            Database::Sqlite(sqlite) => Ok(sqlite.execute_batch(schema)?),
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.create_tables(schema),
        }
    }

    pub fn has_tables(&self) -> Result<bool> {
        match &self.database {
            Database::Sqlite(sqlite) => Ok(sqlite.query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table')",
                [],
                |row| row.get(0),
            )?),
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.has_tables(),
        }
    }

    /// The format of the store, 0 for a new one.
    pub fn format(&self) -> Result<u32> {
        match &self.database {
            Database::Sqlite(sqlite) => {
                Ok(sqlite.pragma_query_value(None, "user_version", |row| row.get(0))?)
            }
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.format(),
        }
    }

    pub fn set_format(&self, format: u32) -> Result<()> {
        match &self.database {
            Database::Sqlite(sqlite) => Ok(sqlite.pragma_update(None, "user_version", format)?),
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.set_format(format),
        }
    }

    /// Changes rows and says how many.
    pub fn execute(&self, sql: &str, params: impl Params) -> Result<usize> {
        match &self.database {
            Database::Sqlite(sqlite) => {
                let mut statement = sqlite.prepare_cached(sql)?;
                Ok(statement.execute(params_from_iter(params.values()?))?)
            }
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.execute(sql, owned(&params)?),
        }
    }

    /// Changes rows, for whoever does not need to know how many. A server hears of it
    /// together with whatever it is asked next, so an error may only show then, when the
    /// transaction is committed at the latest.
    pub fn write(&self, sql: &str, params: impl Params) -> Result<()> {
        match &self.database {
            Database::Sqlite(_) => self.execute(sql, params).map(drop),
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.write(sql, owned(&params)?),
        }
    }

    /// Runs several statements that take no values.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        match &self.database {
            Database::Sqlite(sqlite) => Ok(sqlite.execute_batch(sql)?),
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.execute_batch(sql),
        }
    }

    fn rows(&self, sql: &str, params: &impl Params) -> Result<Vec<Row>> {
        match &self.database {
            Database::Sqlite(sqlite) => {
                let mut statement = sqlite.prepare_cached(sql)?;
                let rows = statement.query_map(params_from_iter(params.values()?), Row::read)?;
                Ok(rows.collect::<rusqlite::Result<_>>()?)
            }
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.rows(sql, owned(params)?),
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
        self.begin()?;
        Ok(Transaction::of(self))
    }

    /// Reads several things as they were at one moment, while others write.
    pub fn read_transaction(&self) -> Result<Transaction<'_>> {
        if self.depth.get() > 0 {
            // The one that is open sees one moment too, and is for it to end.
            return Ok(Transaction {
                connection: self,
                open: false,
            });
        }
        match &self.database {
            Database::Sqlite(sqlite) => sqlite.execute_batch("BEGIN DEFERRED")?,
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.begin_reading()?,
        }
        self.depth.set(1);
        self.count.set(self.count.get() + 1);
        Ok(Transaction::of(self))
    }

    /// Which transaction is open, if one is. Until it ends nobody else can change what
    /// it has read.
    pub fn open_transaction(&self) -> Option<u64> {
        (self.depth.get() > 0).then(|| self.count.get())
    }

    /// Whether [`Self::note`] was told this in the transaction that is open.
    pub fn is_known(&self, fact: &str) -> bool {
        let known = self.known.borrow();
        let known = known.as_ref().map(|(then, known)| (*then, known.as_str()));
        known.is_some() && known == self.open_transaction().map(|now| (now, fact))
    }

    /// Remembers something that is true until the open transaction ends.
    pub fn note(&self, fact: String) {
        *self.known.borrow_mut() = self.open_transaction().map(|now| (now, fact));
    }

    /// Starts to write until [`Self::commit`] or [`Self::roll_back`]. Inside another
    /// transaction it is a part of that one, which stores all of its parts or none.
    pub fn begin(&self) -> Result<()> {
        if self.depth.get() == 0 {
            match &self.database {
                Database::Sqlite(sqlite) => sqlite.execute_batch("BEGIN IMMEDIATE")?,
                #[cfg(feature = "postgres")]
                Database::Postgres(server) => server.begin_writing()?,
            }
            self.count.set(self.count.get() + 1);
        }
        self.depth.set(self.depth.get() + 1);
        Ok(())
    }

    /// When it fails the transaction is still open, to be rolled back.
    pub fn commit(&self) -> Result<()> {
        if self.depth.get() <= 1 {
            if self.part_failed.get() {
                return Err(Failure::Other(
                    "a part of the transaction failed, so it cannot be committed".into(),
                ));
            }
            match &self.database {
                Database::Sqlite(sqlite) => sqlite.execute_batch("COMMIT")?,
                #[cfg(feature = "postgres")]
                Database::Postgres(server) => server.commit()?,
            }
        }
        self.depth.set(self.depth.get().saturating_sub(1));
        Ok(())
    }

    /// Of a part, it makes sure that the whole transaction is rolled back too.
    pub fn roll_back(&self) -> Result<()> {
        let depth = self.depth.get();
        self.depth.set(depth.saturating_sub(1));
        self.part_failed.set(depth > 1);
        if depth > 1 {
            return Ok(());
        }
        match &self.database {
            Database::Sqlite(sqlite) => Ok(sqlite.execute_batch("ROLLBACK")?),
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.roll_back(),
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
        match &self.database {
            Database::Sqlite(sqlite) => sqlite
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))
                .map_err(Failure::from)?,
            #[cfg(feature = "postgres")]
            Database::Postgres(server) => server.forget_deleted()?,
        }
        Ok(deleted)
    }

    fn overwrite_deleted(&self, on: bool) -> Result<()> {
        match &self.database {
            Database::Sqlite(sqlite) => Ok(sqlite.pragma_update(None, "secure_delete", on)?),
            #[cfg(feature = "postgres")]
            Database::Postgres(_) => Ok(()),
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

    pub fn write(&mut self, params: impl Params) -> Result<()> {
        self.connection.write(&self.sql, params)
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
    /// Whether it still has to be ended, which is not so for a read inside another.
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
        if self.open {
            self.connection.commit()?;
            self.open = false;
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn names(store: &Connection) -> Vec<String> {
        let mut all = store.prepare("SELECT name FROM t ORDER BY name").unwrap();
        let names = all.query_map([0_i64; 0], |row| row.get(0)).unwrap();
        names.collect::<Result<_>>().unwrap()
    }

    /// In a file, and in a server too when `VETFLOW_TEST_POSTGRES` says where it is.
    #[test]
    fn a_transaction_stores_all_of_its_parts_or_none() {
        stores_all_or_none(":memory:");
        #[cfg(feature = "postgres")]
        if let Ok(server) = std::env::var("VETFLOW_TEST_POSTGRES") {
            stores_all_or_none(&format!("{server}?schema=inner_transactions"));
        }
    }

    fn stores_all_or_none(location: &str) {
        let store = Connection::open(Path::new(location)).unwrap();
        store.execute_batch("CREATE TABLE t (name TEXT)").unwrap();
        let add = |name: &str| store.execute("INSERT INTO t VALUES (?1)", [name]);

        store.begin().unwrap();
        add("a").unwrap();
        let part = store.transaction().unwrap();
        add("b").unwrap();
        part.commit().unwrap();
        // One that only read and was left is no failure.
        drop(store.read_transaction().unwrap());
        store.commit().unwrap();
        assert_eq!(names(&store), ["a", "b"]);

        store.begin().unwrap();
        add("c").unwrap();
        drop(store.transaction().unwrap());
        store.commit().unwrap_err();
        store.roll_back().unwrap();
        assert_eq!(names(&store), ["a", "b"]);

        // What happened in that one is forgotten.
        store.begin().unwrap();
        add("d").unwrap();
        store.commit().unwrap();
        assert_eq!(names(&store), ["a", "b", "d"]);

        // A server says at the commit, at the latest, that a change failed.
        store.begin().unwrap();
        store
            .write("INSERT INTO t VALUES (?1)", ["e"])
            .and_then(|()| store.write("INSERT INTO nowhere VALUES (?1)", ["e"]))
            .and_then(|()| store.commit())
            .unwrap_err();
        store.roll_back().unwrap();
        store.write("INSERT INTO t VALUES (?1)", ["f"]).unwrap();
        assert_eq!(names(&store), ["a", "b", "d", "f"]);

        store.begin().unwrap();
        store.note("the turn is ours".into());
        assert!(store.is_known("the turn is ours") && !store.is_known("another"));
        store.commit().unwrap();
        assert!(!store.is_known("the turn is ours"));
        store.begin().unwrap();
        assert!(!store.is_known("the turn is ours"));
        store.roll_back().unwrap();
        store.execute_batch("DROP TABLE t").unwrap();
    }
}
