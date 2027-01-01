//! A finished run taken to another machine, to study it there.
//!
//! What travels is text. Its first line names the format, and every other line is a
//! message of a Noise `X` handshake in hexadecimal, so only the owner of one key can
//! read it and they know which key packed it. It goes in a file or through
//! `vetflow --host`, and it is the same in both.
//!
//! The content goes sealed as it is stored, with the key of that run next to it. The
//! hash chain covers the sealed bytes, so sealing them again with another key would
//! break the history and its signatures. The key opens nothing but that run, and the
//! store that receives it seals it with its own master key.

use std::collections::HashMap;
use std::io::{BufRead, Write};

use serde::{Deserialize, Serialize};
use snow::params::NoiseParams;
use snow::{Builder, TransportState};
use zeroize::Zeroizing;

use crate::channel::{ChannelError, MAX_FRAME, from_hex, read_handshake, refused, to_hex};
use crate::keys::{self, Key};
use crate::remote::{Identity, PublicKey};
use crate::sql::{self, Connection, Optional, Param, Row, Value, params};
use crate::store::now_ms;
use crate::{Error, STORE_FORMAT, Signers, Store};

const NOISE: &str = "Noise_X_25519_ChaChaPoly_BLAKE2s";
/// Bound to the handshake, so that one of something else is never taken for this.
const PROLOGUE: &[u8] = b"vetflow run";
const FIRST_LINE: &str = "vetflow run 1";
/// The tag of a frame and the byte that says whether its message goes on.
const CHUNK: usize = MAX_FRAME - 17;

/// A table with what there is to know of a run. The ones that say who executes it or
/// what it waits for are about the machine where it ran.
struct Table {
    name: &'static str,
    /// The column with the id of the run.
    run: &'static str,
    columns: &'static str,
    order: &'static str,
    /// The column that numbers its rows, when other tables point at it. The numbers
    /// are others in the store where they arrive.
    number: Option<&'static str>,
    /// Which of the columns points at another table, and at which one.
    points: Option<(usize, &'static str)>,
}

/// In an order where each one only points at those before it.
const TABLES: &[Table] = &[
    Table {
        name: "runs",
        run: "id",
        columns: "project, flow, params, created_at, replay_of, replay_from, replay_live, head, \
                  signer, signature",
        order: "id",
        number: None,
        points: None,
    },
    Table {
        name: "blobs",
        run: "run_id",
        columns: "hash, data",
        order: "hash",
        number: None,
        points: None,
    },
    Table {
        name: "controls",
        run: "run_id",
        columns: "action, task, output, actor, reason, reason_id, requested_at, signer, \
                  signature, applied_at",
        order: "id",
        number: Some("id"),
        points: None,
    },
    Table {
        name: "transitions",
        run: "run_id",
        columns: "request, task, attempt, state, reason, actor, output, labels, at, hash",
        order: "seq",
        number: Some("seq"),
        points: Some((0, "controls")),
    },
    Table {
        name: "verdicts",
        run: "run_id",
        columns: "transition, task, attempt, verifier, passed, feedback, took_ms, at",
        order: "seq",
        number: None,
        points: Some((0, "transitions")),
    },
    Table {
        name: "steps",
        run: "run_id",
        columns: "transition, task, attempt, name, nth, request, answer, error, started_at, \
                  took_ms, input_tokens, output_tokens, cost",
        order: "seq",
        number: None,
        points: Some((0, "transitions")),
    },
    Table {
        name: "budgets",
        run: "run_id",
        columns: "task, is_flow, tokens, cost, time_ms, steps",
        order: "seq",
        number: None,
        points: None,
    },
    Table {
        name: "dependencies",
        run: "run_id",
        columns: "task, after",
        order: "task, after",
        number: None,
        points: None,
    },
    Table {
        name: "logs",
        run: "run_id",
        columns: "task, attempt, line, at",
        order: "seq",
        number: None,
        points: None,
    },
];

/// Where a run that was pulled from another machine comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Pulled {
    /// The key of who packed it there.
    pub from: PublicKey,
    /// When it arrived, in Unix milliseconds.
    pub at: i64,
}

/// Someone who took a copy of a run, as [`Store::copies`] lists them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct RunCopy {
    /// Who asked for it, as they are called here.
    pub actor: String,
    /// The only key that can read the copy.
    pub key: PublicKey,
    /// Unix milliseconds.
    pub at: i64,
}

/// The first message, which the handshake itself carries.
#[derive(Serialize, Deserialize)]
struct Hello {
    store_format: u32,
    /// Who packed it. The handshake proves it, since its own key comes from this one.
    key: PublicKey,
    run: String,
}

/// A row, without its bytes, which come after it in the same message.
#[derive(Serialize, Deserialize)]
struct Header {
    table: String,
    number: Option<i64>,
    cells: Vec<Cell>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Cell {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    /// How many of the bytes are of this one.
    Bytes(usize),
}

impl Store {
    /// Writes a copy of a finished run that only the owner of `to` can read, with all
    /// that is known of it, and notes that `actor` took it. See [`Store::unpack`].
    ///
    /// Limit: each kind of row of the run is read whole, so its outputs have to fit in
    /// memory together.
    pub fn pack(
        &self,
        run_id: &str,
        to: &PublicKey,
        actor: &str,
        mut out: impl Write,
    ) -> Result<(), Error> {
        if !self.run_state(run_id)?.is_some_and(|s| s.is_terminal()) {
            return Err(Error::RunNotFinished(run_id.into()));
        }
        let run_key = self.run_key(run_id)?;
        // Noted before, so that no copy leaves without a trace.
        self.conn.write(
            "INSERT INTO run_copies (run_id, actor, key, at) VALUES (?1, ?2, ?3, ?4)",
            params![run_id, actor, to.to_string(), now_ms()],
        )?;

        let tx = self.conn.read_transaction()?;
        let mut sealer = Sealer::start(self.signer()?, to, run_id, &mut out)?;
        sealer.send(run_key.as_bytes())?;
        for table in TABLES {
            let sql = format!(
                "SELECT {}, {} FROM {} WHERE {} = ?1 ORDER BY {}",
                table.number.unwrap_or("NULL"),
                table.columns,
                table.name,
                table.run,
                table.order
            );
            let mut statement = tx.prepare(&sql)?;
            let mut rows = statement.query([run_id])?;
            while let Some(row) = rows.next()? {
                sealer.send(&to_bytes(table, row)?)?;
            }
        }
        // Without it, a copy that was cut short would look like a whole one.
        sealer.send(&[])?;
        out.flush().map_err(cannot_pack)
    }

    /// Takes a run that [`Store::pack`] wrote for the key of this user, or for the one
    /// of [`Store::signed_by`], and returns its id. Only a key in `known` may have
    /// packed it. Nothing stays here unless its history is intact.
    ///
    /// The run can be read, verified and replayed. It never goes on, and neither the
    /// schedules, the cache nor the numbers of its flow count it.
    pub fn unpack(&mut self, packed: impl BufRead, known: &Signers) -> Result<String, Error> {
        let (hello, mut opener) = Opener::start(self.signer()?, packed)?;
        if !known.know(&hello.key) {
            return Err(Error::Remote(format!(
                "this run was packed with a key not known here, {}. If you trust its owner, \
                 `vetflow remote trust <NAME> {}` remembers it",
                hello.key, hello.key
            )));
        }
        if hello.store_format != STORE_FORMAT {
            return Err(Error::StoreFormat {
                found: hello.store_format,
                expected: STORE_FORMAT,
            });
        }
        // Ids are shown on terminals and pages, so nothing else passes for one.
        let run_id = hello.run;
        ulid::Ulid::from_string(&run_id).map_err(|_| damaged())?;
        let run_key = Key::from_slice(&opener.next()?)?;
        let sealed_key = self
            .master()?
            .seal(run_key.as_bytes(), &keys::run_context(&run_id))?;

        let tx = self.conn.transaction()?;
        let here = tx.query_row("SELECT 1 FROM runs WHERE id = ?1", [&run_id], |r| {
            r.get::<i64>(0)
        });
        if here.optional()?.is_some() {
            return Err(Error::Remote(format!("run {run_id} is already here")));
        }
        let mut numbers = Numbers::default();
        loop {
            let message = opener.next()?;
            if message.is_empty() {
                break;
            }
            insert(&tx, &run_id, &message, &mut numbers)?;
        }
        tx.write(
            "UPDATE runs SET pulled_from = ?2, pulled_at = ?3 WHERE id = ?1",
            params![run_id, hello.key.to_string(), now_ms()],
        )?;
        tx.write(
            "INSERT INTO run_keys (run_id, key) VALUES (?1, ?2)",
            params![run_id, sealed_key],
        )?;
        if let Some(broken) = self.verify(&run_id)? {
            return Err(Error::Remote(format!(
                "the history of run {run_id} is not intact, {broken}"
            )));
        }
        // It opens them, so the key is the one of this run.
        self.params(&run_id)?;
        if !self.run_state(&run_id)?.is_some_and(|s| s.is_terminal()) {
            return Err(Error::RunNotFinished(run_id));
        }
        tx.commit()?;
        Ok(run_id)
    }

    /// Who took a copy of a run to another machine, oldest first.
    pub fn copies(&self, run_id: &str) -> Result<Vec<RunCopy>, Error> {
        let mut statement = self
            .conn
            .prepare("SELECT actor, key, at FROM run_copies WHERE run_id = ?1 ORDER BY seq")?;
        let copies = statement.query_map([run_id], |r| {
            Ok(RunCopy {
                actor: r.get(0)?,
                key: key_at(r, 1)?,
                at: r.get(2)?,
            })
        })?;
        Ok(copies.collect::<Result<_, _>>()?)
    }
}

/// A public key in a column of text.
pub(crate) fn key_at(row: &Row, i: usize) -> sql::Result<PublicKey> {
    let text: String = row.get(i)?;
    text.parse().map_err(|err: ChannelError| row.unlike(i, err))
}

fn cannot_pack(err: impl std::fmt::Display) -> Error {
    Error::Remote(format!("cannot pack the run, {err}"))
}

fn damaged() -> Error {
    Error::Remote("the packed run is damaged or not whole".into())
}

/// The numbers that the rows of each table have here, by the ones they had.
type Numbers = HashMap<(&'static str, i64), i64>;

/// A row as a line of JSON and then its bytes one after another.
fn to_bytes(table: &Table, row: Row) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    let number = row.get(0)?;
    let mut cells = Vec::with_capacity(row.0.len());
    for value in row.0.into_iter().skip(1) {
        cells.push(match value {
            Value::Null => Cell::Null,
            Value::Integer(number) => Cell::Integer(number),
            Value::Real(number) => Cell::Real(number),
            Value::Text(text) => Cell::Text(text),
            Value::Blob(blob) => {
                bytes.extend_from_slice(&blob);
                Cell::Bytes(blob.len())
            }
        });
    }
    let header = Header {
        table: table.name.into(),
        number,
        cells,
    };
    let mut message = serde_json::to_vec(&header)?;
    message.push(b'\n');
    message.extend(bytes);
    Ok(message)
}

/// Stores a row that [`to_bytes`] wrote, as one of `run_id` whatever it says.
fn insert(
    conn: &Connection,
    run_id: &str,
    message: &[u8],
    numbers: &mut Numbers,
) -> Result<(), Error> {
    let end = message.iter().position(|byte| *byte == b'\n');
    let (header, bytes) = message.split_at(end.ok_or_else(damaged)?);
    let mut bytes = &bytes[1..];
    let header: Header = serde_json::from_slice(header)?;
    let table = TABLES.iter().find(|table| table.name == header.table);
    let table = table.ok_or_else(damaged)?;
    if header.cells.len() != table.columns.split(", ").count() {
        return Err(damaged());
    }

    let mut values = vec![Value::Text(run_id.into())];
    for cell in header.cells {
        values.push(match cell {
            Cell::Null => Value::Null,
            Cell::Integer(number) => Value::Integer(number),
            Cell::Real(number) => Value::Real(number),
            Cell::Text(text) => Value::Text(text),
            Cell::Bytes(len) => {
                let (own, rest) = bytes.split_at_checked(len).ok_or_else(damaged)?;
                bytes = rest;
                Value::Blob(own.into())
            }
        });
    }
    if let Some((column, other)) = table.points
        && let Value::Integer(number) = &mut values[column + 1]
    {
        *number = *numbers.get(&(other, *number)).ok_or_else(damaged)?;
    }

    let places: Vec<String> = (1..=values.len()).map(|n| format!("?{n}")).collect();
    let sql = format!(
        "INSERT INTO {} ({}, {}) VALUES ({})",
        table.name,
        table.run,
        table.columns,
        places.join(", ")
    );
    let values: Vec<&dyn Param> = values.iter().map(|value| value as &dyn Param).collect();
    match (table.number, header.number) {
        (Some(column), Some(number)) => {
            let sql = format!("{sql} RETURNING {column}");
            let here = conn.query_row(&sql, values.as_slice(), |r| r.get(0))?;
            numbers.insert((table.name, number), here);
        }
        _ => conn.write(&sql, values.as_slice())?,
    }
    Ok(())
}

fn noise() -> NoiseParams {
    NOISE.parse().expect("a valid Noise pattern")
}

/// Writes messages for one person.
struct Sealer<W> {
    noise: TransportState,
    out: W,
}

impl<W: Write> Sealer<W> {
    fn start(own: &Identity, to: &PublicKey, run_id: &str, mut out: W) -> Result<Self, Error> {
        let hello = serde_json::to_vec(&Hello {
            store_format: STORE_FORMAT,
            key: own.public_key(),
            run: run_id.into(),
        })?;
        let (noise, first) = first_message(own, to, &hello).map_err(cannot_pack)?;
        writeln!(out, "{FIRST_LINE}\n{}", to_hex(&first)).map_err(cannot_pack)?;
        Ok(Self { noise, out })
    }

    /// An empty message is the last one.
    fn send(&mut self, message: &[u8]) -> Result<(), Error> {
        let mut chunks = message.chunks(CHUNK).peekable();
        let mut frame = vec![0; MAX_FRAME];
        loop {
            let chunk = chunks.next().unwrap_or_default();
            let is_last = chunks.peek().is_none();
            let plain = Zeroizing::new([&[u8::from(is_last)], chunk].concat());
            let len = self
                .noise
                .write_message(&plain, &mut frame)
                .map_err(cannot_pack)?;
            writeln!(self.out, "{}", to_hex(&frame[..len])).map_err(cannot_pack)?;
            if is_last {
                return Ok(());
            }
        }
    }
}

fn first_message(
    own: &Identity,
    to: &PublicKey,
    hello: &[u8],
) -> Result<(TransportState, Vec<u8>), ChannelError> {
    let mut noise = Builder::new(noise())
        .prologue(PROLOGUE)?
        .local_private_key(own.for_handshake().as_slice())?
        .remote_public_key(&to.for_handshake()?)?
        .build_initiator()?;
    let mut frame = vec![0; MAX_FRAME];
    let len = noise.write_message(hello, &mut frame)?;
    frame.truncate(len);
    Ok((noise.into_transport_mode()?, frame))
}

/// Reads what a [`Sealer`] wrote.
struct Opener<R> {
    noise: TransportState,
    packed: R,
}

impl<R: BufRead> Opener<R> {
    fn start(own: &Identity, mut packed: R) -> Result<(Hello, Self), Error> {
        if read_line(&mut packed)? != FIRST_LINE {
            return Err(Error::Remote(format!(
                "this is not a run that this vetflow can unpack, which begins with `{FIRST_LINE}`"
            )));
        }
        let first = from_hex(&read_line(&mut packed)?).ok_or_else(damaged)?;
        let (noise, hello) = read_first(own, &first).map_err(|err| {
            Error::Remote(format!(
                "the packed run cannot be read with your key, {err}"
            ))
        })?;
        Ok((hello, Self { noise, packed }))
    }

    /// Fails at the end of what was packed, since the last message says that it is.
    fn next(&mut self) -> Result<Zeroizing<Vec<u8>>, Error> {
        let mut message = Zeroizing::new(Vec::new());
        let mut plain = Zeroizing::new(vec![0; MAX_FRAME]);
        loop {
            let frame = from_hex(&read_line(&mut self.packed)?).ok_or_else(damaged)?;
            let len = self
                .noise
                .read_message(&frame, &mut plain)
                .map_err(|_| damaged())?;
            let (is_last, chunk) = plain[..len].split_first().ok_or_else(damaged)?;
            message.extend_from_slice(chunk);
            if *is_last == 1 {
                return Ok(message);
            }
        }
    }
}

fn read_first(own: &Identity, first: &[u8]) -> Result<(TransportState, Hello), ChannelError> {
    let mut noise = Builder::new(noise())
        .prologue(PROLOGUE)?
        .local_private_key(own.for_handshake().as_slice())?
        .build_responder()?;
    let hello: Hello = serde_json::from_slice(&read_handshake(&mut noise, first)?)?;
    if noise.get_remote_static() != Some(hello.key.for_handshake()?.as_slice()) {
        return Err(refused("it has the key of someone else"));
    }
    Ok((noise.into_transport_mode()?, hello))
}

/// Limit: a line is as long as the largest frame. One without an end is not read whole.
fn read_line(packed: &mut impl BufRead) -> Result<String, Error> {
    let most = 2 * MAX_FRAME as u64 + 2;
    let mut line = String::new();
    std::io::Read::take(packed, most)
        .read_line(&mut line)
        .map_err(|err| Error::Remote(format!("cannot read the packed run, {err}")))?;
    Ok(line.trim_end().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nobody_packs_with_the_name_of_someone_else() {
        let (ana, thief) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let to = Identity::generate().unwrap();
        let hello = Hello {
            store_format: STORE_FORMAT,
            key: ana.public_key(),
            run: "01".into(),
        };
        let hello = serde_json::to_vec(&hello).unwrap();
        let (_, honest) = first_message(&ana, &to.public_key(), &hello).unwrap();
        assert!(read_first(&to, &honest).is_ok());
        let (_, forged) = first_message(&thief, &to.public_key(), &hello).unwrap();
        let err = read_first(&to, &forged).err().unwrap().to_string();
        assert!(err.contains("the key of someone else"), "{err}");
    }
}
