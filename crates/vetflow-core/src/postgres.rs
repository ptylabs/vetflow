//! A store in Postgres. It holds the same tables as a store in a file and is asked
//! with the same SQL, which is translated here where the two databases differ.
//!
//! Whoever writes takes the turn of the whole store first, as in SQLite. So rows are
//! numbered in the order in which others see them, and what the engine relies on
//! holds in both.

use std::collections::HashMap;
use std::error::Error as _;
use std::future::poll_fn;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Mutex, mpsc};
use std::task::Poll;
use std::time::Duration;

use tokio::runtime::Runtime;
use tokio::task::JoinHandle;
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Config, Statement};
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::sql::{BUSY_TIMEOUT, Failure, Result, Row, Value};

/// The schema that holds the tables when the location does not name one.
const DEFAULT_SCHEMA: &str = "vetflow";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// After so long without an answer, the server is taken for gone.
const SILENCE: Duration = Duration::from_secs(30);
/// Postgres shortens longer names without saying so.
const LONGEST_NAME: usize = 63;
/// How many changes may wait to be sent, so that they do not fill the memory.
const MOST_WAITING: usize = 100;

type Order = Box<dyn FnOnce(&mut Session) + Send>;

/// A connection to the server. It lives in a thread of its own, because it waits with
/// a Tokio runtime inside, which cannot be done from a task of another.
pub(crate) struct Server {
    orders: mpsc::Sender<Order>,
    key: PoolKey,
}

/// The process, since a fork copies the list below without its threads, and a hash of
/// the location, which may have a password.
type PoolKey = (u32, blake3::Hash);

/// Connections that nobody uses now. A new one takes as long as many statements, and
/// the server then has to learn about each table again.
static IDLE: Mutex<Vec<(PoolKey, mpsc::Sender<Order>)>> = Mutex::new(Vec::new());
/// How many of them are kept. The one that has waited longest gives way to another.
const MOST_IDLE: usize = 4;

impl Server {
    pub fn connect(location: &str) -> Result<Self> {
        let key = (std::process::id(), blake3::hash(location.as_bytes()));
        let orders = match take_idle(key) {
            Some(orders) => orders,
            None => Self::start(location)?,
        };
        Ok(Self { orders, key })
    }

    fn start(location: &str) -> Result<mpsc::Sender<Order>> {
        let place = Place::parse(location)?;
        let (orders, received) = mpsc::channel::<Order>();
        let (opened, open) = mpsc::channel();
        std::thread::Builder::new()
            .name("vetflow-postgres".into())
            .spawn(move || match Session::open(place) {
                Ok(mut session) => {
                    let _ = opened.send(Ok(()));
                    for order in received {
                        order(&mut session);
                    }
                    session.line.close();
                }
                Err(err) => {
                    let _ = opened.send(Err(err));
                }
            })
            .map_err(|err| Failure::Other(format!("cannot start a thread: {err}")))?;
        open.recv().map_err(|_| stopped())??;
        Ok(orders)
    }

    fn ask<T: Send + 'static>(
        &self,
        order: impl FnOnce(&mut Session) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (answer, answered) = mpsc::channel();
        let order = Box::new(move |session: &mut Session| {
            let _ = answer.send(order(session));
        });
        self.orders.send(order).map_err(|_| stopped())?;
        answered.recv().map_err(|_| stopped())?
    }

    pub fn execute(&self, sql: &str, values: Vec<Value>) -> Result<usize> {
        let sql = sql.to_owned();
        self.ask(move |session| session.execute(&sql, values))
    }

    pub fn write(&self, sql: &str, values: Vec<Value>) -> Result<()> {
        let sql = sql.to_owned();
        self.ask(move |session| session.write(&sql, values))
    }

    pub fn rows(&self, sql: &str, values: Vec<Value>) -> Result<Vec<Row>> {
        let sql = sql.to_owned();
        self.ask(move |session| session.rows(&sql, values))
    }

    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        let sql = sql.to_owned();
        self.ask(move |session| session.batch(&sql))
    }

    pub fn create_tables(&self, schema: &str) -> Result<()> {
        self.execute_batch(&translate_schema(schema))
    }

    pub fn has_tables(&self) -> Result<bool> {
        let sql = "SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = current_schema())";
        let rows = self.rows(sql, Vec::new())?;
        rows.first().map_or(Ok(false), |row| row.get(0))
    }

    /// The format of the store, 0 for a new one.
    pub fn format(&self) -> Result<u32> {
        let known = "SELECT to_regclass('store_format') IS NOT NULL";
        let rows = self.rows(known, Vec::new())?;
        if !rows.first().map_or(Ok(false), |row| row.get::<bool>(0))? {
            return Ok(0);
        }
        let rows = self.rows("SELECT format FROM store_format", Vec::new())?;
        rows.first().map_or(Ok(0), |row| row.get(0))
    }

    pub fn set_format(&self, format: u32) -> Result<()> {
        self.ask(move |session| {
            session.batch(&format!(
                "CREATE TABLE store_format (format BIGINT NOT NULL);
                 INSERT INTO store_format VALUES ({format})"
            ))
        })
    }

    pub fn begin_writing(&self) -> Result<()> {
        self.ask(Session::begin_writing)
    }

    pub fn begin_reading(&self) -> Result<()> {
        self.ask(|session| session.begin("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY".into()))
    }

    pub fn commit(&self) -> Result<()> {
        self.ask(Session::commit)
    }

    pub fn roll_back(&self) -> Result<()> {
        self.ask(Session::roll_back)
    }

    /// Writes the tables that hold keys and events anew, without the rows that were
    /// deleted from them.
    pub fn forget_deleted(&self) -> Result<()> {
        self.ask(|session| {
            session.batch("VACUUM FULL run_keys")?;
            session.batch("VACUUM FULL events")
        })
    }
}

fn take_idle(key: PoolKey) -> Option<mpsc::Sender<Order>> {
    let mut idle = IDLE.lock().ok()?;
    let at = idle.iter().position(|(other, _)| *other == key)?;
    Some(idle.remove(at).1)
}

impl Drop for Server {
    /// Leaves the connection for the next one that opens the same store.
    fn drop(&mut self) {
        let undo = |session: &mut Session| {
            if session.transaction != Transaction::None {
                let _ = session.roll_back();
            }
        };
        if self.orders.send(Box::new(undo)).is_err() {
            return;
        }
        if let Ok(mut idle) = IDLE.lock() {
            if idle.len() == MOST_IDLE {
                idle.remove(0);
            }
            idle.push((self.key, self.orders.clone()));
        }
    }
}

fn stopped() -> Failure {
    Failure::Other("the connection to Postgres stopped".into())
}

/// Whether an error says that the server was too busy or could not be reached, which
/// passes.
pub(crate) fn is_busy(err: &tokio_postgres::Error) -> bool {
    match err.code() {
        Some(code) => {
            // Classes 08 and 57P are about the connection, such as a restart.
            code.code().starts_with("08")
                || code.code().starts_with("57P")
                || *code == SqlState::LOCK_NOT_AVAILABLE
                || *code == SqlState::T_R_DEADLOCK_DETECTED
                || *code == SqlState::TOO_MANY_CONNECTIONS
                || *code == SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT
        }
        None => lost(err),
    }
}

/// Whether the connection is no longer there.
fn lost(err: &tokio_postgres::Error) -> bool {
    err.is_closed()
        || err.code() == Some(&SqlState::ADMIN_SHUTDOWN)
        || err.source().is_some_and(|why| why.is::<std::io::Error>())
}

/// The error with the reason that the client keeps apart.
pub(crate) fn describe(err: &tokio_postgres::Error) -> String {
    if let Some(answer) = err.as_db_error() {
        return format!("Postgres: {}", answer.message());
    }
    match err.source() {
        Some(why) => format!("Postgres: {err}: {why}"),
        None => format!("Postgres: {err}"),
    }
}

/// What a location says.
struct Place {
    config: Config,
    schema: String,
}

impl Place {
    fn parse(location: &str) -> Result<Self> {
        let (address, query) = location.split_once('?').unwrap_or((location, ""));
        let mut schema = DEFAULT_SCHEMA;
        let mut says_tls = false;
        let mut options = Vec::new();
        for option in query.split('&').filter(|option| !option.is_empty()) {
            match option.split_once('=') {
                Some(("schema", name)) => schema = name,
                Some(("sslmode", mode)) => {
                    says_tls = true;
                    // The certificate is always verified.
                    let mode = match mode {
                        "verify-ca" | "verify-full" => "require",
                        other => other,
                    };
                    options.push(format!("sslmode={mode}"));
                }
                _ => options.push(option.to_owned()),
            }
        }
        if !is_plain_name(schema) {
            return Err(Failure::Other(format!(
                "`{schema}` cannot be the schema of a store, use lower case letters, digits and _"
            )));
        }
        let mut config: Config = format!("{address}?{}", options.join("&")).parse()?;
        if !says_tls && !config.get_hosts().iter().all(is_this_machine) {
            config.ssl_mode(SslMode::Require);
        }
        if config.get_password().is_none()
            && let Ok(password) = std::env::var("PGPASSWORD")
        {
            config.password(password);
        }
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(CONNECT_TIMEOUT);
        }
        if config.get_application_name().is_none() {
            config.application_name("vetflow");
        }
        config.keepalives_idle(SILENCE);
        config.tcp_user_timeout(SILENCE);
        Ok(Self {
            config,
            schema: schema.to_owned(),
        })
    }

    fn connect(&self) -> Result<Line> {
        let tls = MakeRustlsConnect::new(crate::tls::client().map_err(Failure::Other)?);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| Failure::Other(format!("cannot start the runtime: {err}")))?;
        let (client, connection) = runtime.block_on(self.config.connect(tls))?;
        // When it fails, whatever is asked next says that the connection is closed.
        let traffic = runtime.spawn(async { drop(connection.await) });
        let mut line = Line {
            client,
            traffic,
            runtime,
            statements: HashMap::new(),
        };
        // A process that stops in the middle of a transaction, as in a machine that
        // goes to sleep, must not keep the turn to write.
        line.ask(&[Message::Batch(format!(
            "SET search_path TO {};
             SET client_min_messages TO warning;
             SET lock_timeout TO {};
             SET idle_in_transaction_session_timeout TO {}",
            self.schema,
            BUSY_TIMEOUT.as_millis(),
            SILENCE.as_millis(),
        ))])?;
        Ok(line)
    }

    /// Takes the turn to write in this store, until the transaction ends.
    fn take_turn(&self) -> String {
        let hash = blake3::hash(format!("vetflow store {}", self.schema).as_bytes());
        let turn = hash
            .as_bytes()
            .first_chunk()
            .map_or(0, |bytes| i64::from_le_bytes(*bytes));
        format!("BEGIN ISOLATION LEVEL READ COMMITTED; SELECT pg_advisory_xact_lock({turn})")
    }
}

fn is_plain_name(name: &str) -> bool {
    name.len() <= LONGEST_NAME
        && name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn is_this_machine(host: &Host) -> bool {
    match host {
        Host::Tcp(name) => {
            let address = name.trim_start_matches('[').trim_end_matches(']');
            name == "localhost" || address.parse().is_ok_and(|ip: IpAddr| ip.is_loopback())
        }
        #[cfg(unix)]
        Host::Unix(_) => true,
    }
}

/// Something to ask the server.
enum Message {
    /// Statements without values.
    Batch(String),
    Change(String, Vec<Param>),
    Read(String, Vec<Param>),
}

#[derive(Default)]
struct Answer {
    rows: Vec<tokio_postgres::Row>,
    changed: u64,
}

type Asked<T> = std::result::Result<T, tokio_postgres::Error>;

/// One connection, and the runtime that moves its traffic while something waits.
struct Line {
    client: Client,
    traffic: JoinHandle<()>,
    runtime: Runtime,
    /// The statements that were asked more than once, prepared, and `None` for those
    /// asked once, since to prepare one takes a trip of its own.
    statements: HashMap<String, Option<Statement>>,
}

impl Line {
    /// Sends all the messages at once and waits for their answers, which takes one trip
    /// to the server and not one for each. The server reads them in order, and the
    /// error is that of the first that failed.
    fn ask(&mut self, messages: &[Message]) -> Asked<Vec<Answer>> {
        for message in messages {
            if let Message::Change(sql, _) | Message::Read(sql, _) = message {
                self.prepare(sql)?;
            }
        }
        self.runtime.block_on(in_order(
            messages
                .iter()
                .map(|message| Box::pin(self.answer(message)) as Pin<Box<_>>)
                .collect(),
        ))
    }

    fn prepare(&mut self, sql: &str) -> Asked<()> {
        match self.statements.get_mut(sql) {
            Some(Some(_)) => {}
            Some(known) => *known = Some(self.runtime.block_on(self.client.prepare(sql))?),
            None => {
                self.statements.insert(sql.to_owned(), None);
            }
        }
        Ok(())
    }

    async fn answer(&self, message: &Message) -> Asked<Answer> {
        let mut answer = Answer::default();
        match message {
            Message::Batch(sql) => self.client.batch_execute(sql).await?,
            Message::Change(sql, values) => {
                answer.changed = match self.statements.get(sql) {
                    Some(Some(known)) => self.client.execute(known, &untyped(values)).await?,
                    _ => self.client.execute_typed(sql, &typed(values)).await?,
                };
            }
            Message::Read(sql, values) => {
                answer.rows = match self.statements.get(sql) {
                    Some(Some(known)) => self.client.query(known, &untyped(values)).await?,
                    _ => self.client.query_typed(sql, &typed(values)).await?,
                };
            }
        }
        Ok(answer)
    }

    /// Says goodbye to the server.
    fn close(self) {
        drop(self.client);
        let goodbye = async { tokio::time::timeout(Duration::from_secs(1), self.traffic).await };
        let _ = self.runtime.block_on(goodbye);
    }
}

/// Runs the futures at the same time, each one started after the one before it.
async fn in_order<T>(mut futures: Vec<Pin<Box<impl Future<Output = Asked<T>>>>>) -> Asked<Vec<T>> {
    let mut answers: Vec<Option<Asked<T>>> = futures.iter().map(|_| None).collect();
    poll_fn(|cx| {
        let mut waits = false;
        for (future, answer) in futures.iter_mut().zip(&mut answers) {
            if answer.is_none() {
                match future.as_mut().poll(cx) {
                    Poll::Ready(done) => *answer = Some(done),
                    Poll::Pending => waits = true,
                }
            }
        }
        if waits {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    answers.into_iter().flatten().collect()
}

/// The connection, inside its thread.
struct Session {
    place: Place,
    line: Line,
    transaction: Transaction,
    /// Changes of the open transaction that go with whatever is asked next.
    waiting: Vec<Message>,
}

#[derive(Clone, Copy, PartialEq)]
enum Transaction {
    None,
    Open,
    /// Postgres answers nothing more in it, and would undo it when asked to commit.
    Failed,
}

impl Session {
    fn open(place: Place) -> Result<Self> {
        let mut session = Self {
            line: place.connect()?,
            place,
            transaction: Transaction::None,
            waiting: Vec::new(),
        };
        let known = session.rows(
            "SELECT to_regnamespace(?1) IS NOT NULL",
            vec![Value::Text(session.place.schema.clone())],
        )?;
        if !known.first().map_or(Ok(false), |row| row.get::<bool>(0))? {
            session.begin_writing()?;
            session.batch(&format!(
                "CREATE SCHEMA IF NOT EXISTS {}",
                session.place.schema
            ))?;
            session.commit()?;
        }
        Ok(session)
    }

    /// Asks for `message` after the changes that wait, and gives its answer.
    fn ask(&mut self, message: Message) -> Result<Answer> {
        let mut messages = std::mem::take(&mut self.waiting);
        messages.push(message);
        let done = match self.line.ask(&messages) {
            // What was outside a transaction can be asked twice, on a new connection
            // when the one there was is gone, as after a restart of the server.
            Err(err) if self.transaction == Transaction::None && lost(&err) => {
                self.line = self.place.connect()?;
                self.line.ask(&messages)
            }
            done => done,
        };
        if done.is_err() && self.transaction == Transaction::Open {
            self.transaction = Transaction::Failed;
        }
        Ok(done?.pop().unwrap_or_default())
    }

    fn begin(&mut self, sql: String) -> Result<()> {
        if let Err(err) = self.ask(Message::Batch(sql)) {
            // The transaction may have begun and then not had its turn.
            let _ = self.roll_back();
            return Err(err);
        }
        self.transaction = Transaction::Open;
        Ok(())
    }

    fn begin_writing(&mut self) -> Result<()> {
        self.begin(self.place.take_turn())
    }

    fn commit(&mut self) -> Result<()> {
        if self.transaction == Transaction::Failed {
            self.roll_back()?;
            return Err(Failure::Other(
                "a transaction with a failed statement cannot be committed".into(),
            ));
        }
        // When one of the changes before it fails, this undoes the transaction.
        let mut messages = std::mem::take(&mut self.waiting);
        messages.push(Message::Batch("COMMIT".into()));
        self.transaction = Transaction::None;
        self.line.ask(&messages)?;
        Ok(())
    }

    fn roll_back(&mut self) -> Result<()> {
        self.waiting.clear();
        self.transaction = Transaction::None;
        self.line.ask(&[Message::Batch("ROLLBACK".into())])?;
        Ok(())
    }

    fn batch(&mut self, sql: &str) -> Result<()> {
        self.ask(Message::Batch(sql.to_owned())).map(drop)
    }

    /// Changes rows and says how many. Alone, it takes the turn to write as a
    /// transaction does.
    fn execute(&mut self, sql: &str, values: Vec<Value>) -> Result<usize> {
        if self.transaction == Transaction::None {
            self.begin_writing()?;
            let changed = self.execute(sql, values);
            return match changed {
                Ok(changed) => self.commit().map(|()| changed),
                Err(err) => {
                    let _ = self.roll_back();
                    Err(err)
                }
            };
        }
        let answer = self.ask(Message::Change(translate(sql), params(values)))?;
        usize::try_from(answer.changed).map_err(|err| Failure::Other(err.to_string()))
    }

    /// Changes rows without waiting for the server. When it fails, whatever is asked
    /// next in the transaction gives the error, its commit at the latest.
    fn write(&mut self, sql: &str, values: Vec<Value>) -> Result<()> {
        if self.transaction == Transaction::None {
            self.begin_writing()?;
            self.write(sql, values)?;
            return self.commit();
        }
        let change = Message::Change(translate(sql), params(values));
        if self.waiting.len() >= MOST_WAITING {
            return self.ask(change).map(drop);
        }
        self.waiting.push(change);
        Ok(())
    }

    fn rows(&mut self, sql: &str, values: Vec<Value>) -> Result<Vec<Row>> {
        let answer = self.ask(Message::Read(translate(sql), params(values)))?;
        answer.rows.iter().map(read).collect()
    }
}

/// The SQL of the store, as Postgres understands it.
fn translate(sql: &str) -> String {
    let mut translated = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some((before, after)) = rest.split_once("json_each(?") {
        translated.push_str(before.strip_suffix("value FROM ").unwrap_or(before));
        let (number, after) = after.split_once(')').unwrap_or((after, ""));
        translated.push_str(&format!(
            "jsonb_array_elements_text(?{number}::text::jsonb)"
        ));
        rest = after;
    }
    translated.push_str(rest);
    translated.replace('?', "$")
}

/// The tables of the store, as Postgres declares them. Text is compared byte by byte,
/// as in SQLite, whatever the language of the server.
fn translate_schema(schema: &str) -> String {
    let code: Vec<&str> = schema
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect();
    code.join("\n")
        .replace(
            "INTEGER PRIMARY KEY AUTOINCREMENT",
            "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY",
        )
        .replace("INTEGER", "BIGINT")
        .replace("BLOB", "BYTEA")
        .replace("REAL", "DOUBLE PRECISION")
        .replace("TEXT", "TEXT COLLATE \"C\"")
        .replace("WITHOUT ROWID", "")
}

/// A value for a statement, written as the type that the server asks for.
#[derive(Debug)]
struct Param(Value);

fn params(values: Vec<Value>) -> Vec<Param> {
    values.into_iter().map(Param).collect()
}

fn untyped(values: &[Param]) -> Vec<&(dyn ToSql + Sync)> {
    values.iter().map(|value| value as _).collect()
}

/// The values with their types, so that the server need not be asked for them first.
fn typed(values: &[Param]) -> Vec<(&(dyn ToSql + Sync), Type)> {
    values
        .iter()
        .map(|value| {
            let ty = match value.0 {
                // The server finds out which one.
                Value::Null => Type::UNKNOWN,
                Value::Integer(_) => Type::INT8,
                Value::Real(_) => Type::FLOAT8,
                Value::Text(_) => Type::TEXT,
                Value::Blob(_) => Type::BYTEA,
            };
            (value as _, ty)
        })
        .collect()
}

impl ToSql for Param {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match (&self.0, ty) {
            (Value::Null, _) => Ok(IsNull::Yes),
            (Value::Integer(number), &Type::INT8) => number.to_sql(ty, out),
            // As in a comparison with a small number.
            (Value::Integer(number), &Type::INT4) => i32::try_from(*number)?.to_sql(ty, out),
            (Value::Real(number), &Type::FLOAT8) => number.to_sql(ty, out),
            (Value::Text(text), &Type::TEXT) => text.to_sql(ty, out),
            (Value::Blob(bytes), &Type::BYTEA) => bytes.to_sql(ty, out),
            (value, ty) => Err(format!("{:?} given for {ty}", value.data_type()).into()),
        }
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// A row with the values that SQLite would give.
fn read(row: &tokio_postgres::Row) -> Result<Row> {
    let value = |(i, column): (usize, &tokio_postgres::Column)| {
        let value = match *column.type_() {
            Type::BOOL => row
                .try_get::<_, Option<bool>>(i)?
                .map(|yes| Value::Integer(yes.into())),
            Type::INT4 => row
                .try_get::<_, Option<i32>>(i)?
                .map(|n| Value::Integer(n.into())),
            Type::INT8 => row.try_get::<_, Option<i64>>(i)?.map(Value::Integer),
            Type::FLOAT8 => row.try_get::<_, Option<f64>>(i)?.map(Value::Real),
            Type::BYTEA => row.try_get::<_, Option<Vec<u8>>>(i)?.map(Value::Blob),
            _ => row.try_get::<_, Option<String>>(i)?.map(Value::Text),
        };
        Ok(value.unwrap_or(Value::Null))
    };
    let values: Result<Vec<Value>> = row.columns().iter().enumerate().map(value).collect();
    values.map(Row)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statements_are_written_as_postgres_understands_them() {
        assert_eq!(
            translate("DELETE FROM a WHERE b = ?1 AND c NOT IN (SELECT value FROM json_each(?12))"),
            "DELETE FROM a WHERE b = $1 AND c NOT IN \
             (SELECT jsonb_array_elements_text($12::text::jsonb))",
        );
    }

    #[test]
    fn only_a_server_of_this_machine_is_used_without_tls() {
        let mode = |location: &str| Place::parse(location).unwrap().config.get_ssl_mode();
        for near in [
            "localhost",
            "127.0.0.1",
            "[::1]",
            // The folder of a socket, which Windows does not have.
            #[cfg(unix)]
            "%2Frun%2Fpostgresql",
        ] {
            assert_eq!(
                mode(&format!("postgres://me@{near}/db")),
                SslMode::Prefer,
                "{near}"
            );
        }
        for far in ["db.example.com", "10.0.0.7", "localhost,db.example.com"] {
            assert_eq!(
                mode(&format!("postgres://me@{far}/db")),
                SslMode::Require,
                "{far}"
            );
        }
        assert_eq!(mode("postgres://me@db/x?sslmode=disable"), SslMode::Disable);
        assert_eq!(
            mode("postgres://me@db/x?sslmode=verify-full"),
            SslMode::Require
        );
    }

    #[test]
    fn a_location_may_name_the_schema() {
        let schema = |location: &str| Place::parse(location).map(|place| place.schema);
        assert_eq!(schema("postgres://me@localhost/db").unwrap(), "vetflow");
        assert_eq!(
            schema("postgres://me@localhost/db?schema=other_2").unwrap(),
            "other_2"
        );
        for wrong in ["", "Other", "a;b", "a\"b", "1a"] {
            assert!(schema(&format!("postgres://me@localhost/db?schema={wrong}")).is_err());
        }
    }
}
