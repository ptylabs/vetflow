//! A store in Postgres. It holds the same tables as a store in a file and is asked
//! with the same SQL, which is translated here where the two databases differ.
//!
//! Whoever writes takes the turn of the whole store first, as in SQLite. So rows are
//! numbered in the order in which others see them, and what the engine relies on
//! holds in both.

use std::collections::HashMap;
use std::error::Error as _;
use std::net::IpAddr;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use postgres::config::{Host, SslMode};
use postgres::error::SqlState;
use postgres::types::private::BytesMut;
use postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use postgres::{Client, Config, Statement};
use rustls::ClientConfig;
use rustls::crypto::ring;
use rustls_platform_verifier::BuilderVerifierExt as _;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::sql::{BUSY_TIMEOUT, Failure, Result, Row, Value};

/// The schema that holds the tables when the location does not name one.
const DEFAULT_SCHEMA: &str = "vetflow";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// After so long without an answer, the server is taken for gone.
const SILENCE: Duration = Duration::from_secs(30);
/// Postgres shortens longer names without saying so.
const LONGEST_NAME: usize = 63;

type Order = Box<dyn FnOnce(&mut Session) + Send>;

/// A connection to the server. It lives in a thread of its own, because its client
/// waits with a Tokio runtime inside, which cannot be done from a task of another.
pub(crate) struct Server {
    orders: mpsc::Sender<Order>,
}

impl Server {
    pub fn connect(location: &str) -> Result<Self> {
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
                }
                Err(err) => {
                    let _ = opened.send(Err(err));
                }
            })
            .map_err(|err| Failure::Other(format!("cannot start a thread: {err}")))?;
        open.recv().map_err(|_| stopped())??;
        Ok(Self { orders })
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
        self.ask(|session| session.begin("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"))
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

fn stopped() -> Failure {
    Failure::Other("the connection to Postgres stopped".into())
}

/// Whether an error says that the server was too busy or could not be reached, which
/// passes.
pub(crate) fn is_busy(err: &postgres::Error) -> bool {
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
fn lost(err: &postgres::Error) -> bool {
    err.is_closed()
        || err.code() == Some(&SqlState::ADMIN_SHUTDOWN)
        || err.source().is_some_and(|why| why.is::<std::io::Error>())
}

/// The error with the reason that the client keeps apart.
pub(crate) fn describe(err: &postgres::Error) -> String {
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

    fn client(&self) -> Result<Client> {
        let mut client = self.config.connect(MakeRustlsConnect::new(tls()?))?;
        // A process that stops in the middle of a transaction, as in a machine that
        // goes to sleep, must not keep the turn to write.
        client.batch_execute(&format!(
            "SET search_path TO {};
             SET client_min_messages TO warning;
             SET lock_timeout TO {};
             SET idle_in_transaction_session_timeout TO {}",
            self.schema,
            BUSY_TIMEOUT.as_millis(),
            SILENCE.as_millis(),
        ))?;
        Ok(client)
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

/// Verifies the server with the certificates that the machine trusts.
fn tls() -> Result<ClientConfig> {
    // The other provider is a C library, see `telemetry.rs`.
    #[expect(deprecated)]
    let crypto = Arc::new(ring::default_provider());
    let failed = |err| Failure::Other(format!("TLS: {err}"));
    Ok(ClientConfig::builder_with_provider(crypto)
        .with_safe_default_protocol_versions()
        .map_err(failed)?
        .with_platform_verifier()
        .map_err(failed)?
        .with_no_client_auth())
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

/// The connection, inside its thread.
struct Session {
    place: Place,
    client: Client,
    /// The statements prepared so far, by their SQL as the store writes it.
    statements: HashMap<String, Statement>,
    transaction: Transaction,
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
            client: place.client()?,
            place,
            statements: HashMap::new(),
            transaction: Transaction::None,
        };
        let known = session.client.query_one(
            "SELECT to_regnamespace($1::text) IS NOT NULL",
            &[&session.place.schema],
        )?;
        if !known.try_get::<_, bool>(0)? {
            session.begin_writing()?;
            session.batch(&format!(
                "CREATE SCHEMA IF NOT EXISTS {}",
                session.place.schema
            ))?;
            session.commit()?;
        }
        Ok(session)
    }

    /// Notes that an error ends the transaction it happened in.
    fn noting<T>(&mut self, done: std::result::Result<T, postgres::Error>) -> Result<T> {
        if done.is_err() && self.transaction == Transaction::Open {
            self.transaction = Transaction::Failed;
        }
        Ok(done?)
    }

    /// Does what can be asked twice, on a new connection when the one there was is
    /// gone, as after a restart of the server.
    fn on_a_live_connection<T>(
        &mut self,
        ask: impl Fn(&mut Self) -> std::result::Result<T, postgres::Error>,
    ) -> Result<T> {
        match ask(self) {
            Err(err) if self.transaction == Transaction::None && lost(&err) => {
                self.client = self.place.client()?;
                self.statements.clear();
                Ok(ask(self)?)
            }
            done => self.noting(done),
        }
    }

    fn begin(&mut self, sql: &str) -> Result<()> {
        self.on_a_live_connection(|session| session.client.batch_execute(sql))
            .inspect_err(|_| {
                // The transaction may have begun and then not had its turn.
                let _ = self.client.batch_execute("ROLLBACK");
            })?;
        self.transaction = Transaction::Open;
        Ok(())
    }

    fn begin_writing(&mut self) -> Result<()> {
        self.begin(&self.place.take_turn())
    }

    fn commit(&mut self) -> Result<()> {
        if self.transaction == Transaction::Failed {
            self.roll_back()?;
            return Err(Failure::Other(
                "a transaction with a failed statement cannot be committed".into(),
            ));
        }
        self.transaction = Transaction::None;
        Ok(self.client.batch_execute("COMMIT")?)
    }

    fn roll_back(&mut self) -> Result<()> {
        self.transaction = Transaction::None;
        Ok(self.client.batch_execute("ROLLBACK")?)
    }

    fn batch(&mut self, sql: &str) -> Result<()> {
        let done = self.client.batch_execute(sql);
        self.noting(done)
    }

    fn prepared(&mut self, sql: &str) -> std::result::Result<Statement, postgres::Error> {
        if let Some(statement) = self.statements.get(sql) {
            return Ok(statement.clone());
        }
        let statement = self.client.prepare(&translate(sql))?;
        self.statements.insert(sql.to_owned(), statement.clone());
        Ok(statement)
    }

    /// Changes rows. Alone, it takes the turn to write as a transaction does.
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
        let values: Vec<Param> = values.into_iter().map(Param).collect();
        let values: Vec<&(dyn ToSql + Sync)> = values.iter().map(|value| value as _).collect();
        let done = self
            .prepared(sql)
            .and_then(|statement| self.client.execute(&statement, &values));
        let changed = self.noting(done)?;
        usize::try_from(changed).map_err(|err| Failure::Other(err.to_string()))
    }

    fn rows(&mut self, sql: &str, values: Vec<Value>) -> Result<Vec<Row>> {
        let values: Vec<Param> = values.into_iter().map(Param).collect();
        let rows = self.on_a_live_connection(|session| {
            let statement = session.prepared(sql)?;
            let values: Vec<&(dyn ToSql + Sync)> = values.iter().map(|value| value as _).collect();
            session.client.query(&statement, &values)
        })?;
        rows.iter().map(read).collect()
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

impl ToSql for Param {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match (&self.0, ty) {
            (Value::Null, _) => Ok(IsNull::Yes),
            (Value::Integer(number), &Type::INT8) => number.to_sql(ty, out),
            (Value::Integer(number), &Type::INT4) => i32::try_from(*number)?.to_sql(ty, out),
            (Value::Integer(number), &Type::BOOL) => (*number != 0).to_sql(ty, out),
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
fn read(row: &postgres::Row) -> Result<Row> {
    let value = |(i, column): (usize, &postgres::Column)| {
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
