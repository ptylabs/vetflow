//! The SQLite store. Its format is in `schema.rs`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::sql::{self, Connection, Optional, Row, params};
use serde_json::{Value, json};
use zeroize::Zeroizing;

use crate::alive;
use crate::budget::{self, AttemptUse, Budget, BudgetEntry, CallsOf, Declared, Spent};
use crate::chain::{self, Break};
use crate::flow::is_instance;
use crate::journal::{Call, NewStep, StepEntry};
use crate::keys::{self, Key, KeyLocation};
use crate::logs::{LogEntry, LogLine};
use crate::pack::{Pulled, key_at};
use crate::remote::{Identity, PublicKey};
use crate::schedule::{Anchor, Ends, Next};
use crate::sign::{self, Doubt, ReasonKey, Request, SignedRequest, Signers, Unproven};
use crate::verify::{NewVerdict, Usage, Verdict, VerdictEntry};
use crate::workers::Present;
use crate::{
    Error, Overlap, Replay, ReplayInfo, RunState, Schedule, TaskState, asks, events, files, pool,
    schema,
};

/// What a run's params are sealed for.
const PARAMS_CONTEXT: &[u8] = b"vetflow params";

/// What an output is sealed for: its id, so sealed data cannot be passed off
/// as another output of the run.
fn output_context(hash: &str) -> Vec<u8> {
    format!("vetflow output {hash}").into_bytes()
}

/// What each text column of a run is sealed for, so a sealed value cannot be
/// moved into a column of another kind.
const REASON_CONTEXT: &[u8] = b"vetflow reason";
const FEEDBACK_CONTEXT: &[u8] = b"vetflow feedback";
const LOG_CONTEXT: &[u8] = b"vetflow log";
const REQUEST_CONTEXT: &[u8] = b"vetflow step request";
const ANSWER_CONTEXT: &[u8] = b"vetflow step answer";
const STEP_ERROR_CONTEXT: &[u8] = b"vetflow step error";
const CONTROL_CONTEXT: &[u8] = b"vetflow control reason";

fn seal_text(key: &Key, text: Option<&str>, context: &[u8]) -> Result<Option<Vec<u8>>, Error> {
    text.map(|text| key.seal(text.as_bytes(), context))
        .transpose()
}

/// Opens the sealed text of one run, taking the run's key from the store the
/// first time a value needs it.
struct TextOpener<'a> {
    store: &'a Store,
    run_id: &'a str,
    key: Option<Key>,
    /// Gives `None` for every text when the key is missing or shredded,
    /// instead of failing, for readers whose metadata is worth having alone.
    metadata_only: bool,
    locked: bool,
}

impl<'a> TextOpener<'a> {
    fn new(store: &'a Store, run_id: &'a str) -> Self {
        Self {
            store,
            run_id,
            key: None,
            metadata_only: false,
            locked: false,
        }
    }

    fn or_metadata_only(store: &'a Store, run_id: &'a str) -> Self {
        Self {
            metadata_only: true,
            ..Self::new(store, run_id)
        }
    }

    fn open(&mut self, sealed: Option<&[u8]>, context: &[u8]) -> Result<Option<String>, Error> {
        let Some(sealed) = sealed else {
            return Ok(None);
        };
        if self.locked {
            return Ok(None);
        }
        let key = match self.key.take() {
            Some(key) => key,
            None => match self.store.run_key(self.run_id) {
                Ok(key) => key,
                Err(Error::Key(_) | Error::RunKeyGone(_)) if self.metadata_only => {
                    self.locked = true;
                    return Ok(None);
                }
                Err(err) => return Err(err),
            },
        };
        let plain = key.open(sealed, context);
        self.key = Some(key);
        let text = String::from_utf8(plain?.to_vec()).map_err(|_| Error::Decrypt)?;
        Ok(Some(text))
    }
}

/// serde_json refuses to read JSON nested deeper than this, so the store
/// refuses to write it rather than keep a value it cannot read back.
pub(crate) const MAX_NESTING: usize = 127;

/// A request written by any process and applied by the one running the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Control {
    /// Running tasks finish, no new ones start.
    Pause,
    /// Running tasks stop and go back to `pending`.
    PauseHard,
    Resume,
    /// Cancel the run, or one task when a task is given.
    Cancel,
    /// Cancel a task and every task that depends on it.
    CancelDownstream,
    /// Run a failed or cancelled task again, with the tasks skipped because of it.
    Retry,
    /// Accept the output of a waiting task, which makes it `verified`.
    Approve,
    /// Turn down the output of a waiting task. The reason is the feedback.
    Reject,
}

impl Control {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pause => "pause",
            Self::PauseHard => "pause_hard",
            Self::Resume => "resume",
            Self::Cancel => "cancel",
            Self::CancelDownstream => "cancel_downstream",
            Self::Retry => "retry",
            Self::Approve => "approve",
            Self::Reject => "reject",
        }
    }
}

impl FromStr for Control {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        Ok(match s {
            "pause" => Self::Pause,
            "pause_hard" => Self::PauseHard,
            "resume" => Self::Resume,
            "cancel" => Self::Cancel,
            "cancel_downstream" => Self::CancelDownstream,
            "retry" => Self::Retry,
            "approve" => Self::Approve,
            "reject" => Self::Reject,
            other => return Err(format!("unknown control: {other}")),
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ControlRequest {
    pub id: i64,
    pub action: Control,
    pub task: Option<String>,
    /// What a person approved or rejected.
    pub output: Option<String>,
    pub actor: String,
    pub reason: Option<String>,
}

/// Last known state of a task in a run.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct TaskSnapshot {
    pub task: String,
    pub state: TaskState,
    pub attempt: u32,
    /// Hash of the output blob, for `done` tasks.
    pub output: Option<String>,
}

/// What a run was created with.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RunInfo {
    pub project: String,
    pub flow: String,
    /// The run it replays, if it is a replay.
    pub replay: Option<ReplayInfo>,
    /// Where it comes from, if it ran on another machine.
    pub pulled: Option<Pulled>,
}

/// Whether the content of a run (params, outputs, logs, reasons, feedback)
/// can be read here. Its metadata always can.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "state", content = "why", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Content {
    Readable,
    /// The master key is not here, or it is not the one of this store.
    NoKey(String),
    /// [`Store::shred`] destroyed the run's key.
    Shredded,
}

/// A project the supervisor starts by running `command` in its folder.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct RegisteredProject {
    pub name: String,
    pub folder: PathBuf,
    pub command: Vec<String>,
    /// Unix milliseconds.
    pub registered_at: i64,
}

/// A flow that some running daemon has.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ServedFlow {
    pub project: String,
    pub flow: String,
    /// When its next schedule fires, in Unix milliseconds.
    pub next_run: Option<i64>,
}

/// A machine that runs tasks for a daemon, as [`Store::workers`] lists it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct WorkerEntry {
    pub name: String,
    /// Where its daemon waits for workers.
    pub address: String,
    /// The names of the tasks it takes.
    pub takes: Vec<String>,
    /// How many tasks it can run at once, 0 when it is not connected.
    pub slots: u32,
    /// The tasks it is running now for any daemon, as `<run>/<task>`.
    pub running: Vec<String>,
    /// When its daemon last had it, in Unix milliseconds.
    pub seen_at: i64,
    /// Whether it gets no more tasks.
    pub retired: bool,
}

/// A task that is ready and has no worker that can run it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct WorkerWait {
    pub task: String,
    /// The worker it waits for, such as "a worker with `gpu`".
    pub needs: String,
    /// When it began to wait, in Unix milliseconds.
    pub since: i64,
}

/// A schedule of a flow, as [`Store::schedules`] lists it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ScheduleEntry {
    pub project: String,
    pub flow: String,
    /// Such as `cron 0 3 * * * Europe/Madrid`.
    pub schedule: String,
    /// `None` once it ended. Times are Unix milliseconds.
    pub next_run: Option<i64>,
    pub started: u32,
    pub succeeded: u32,
    pub ended_at: Option<i64>,
    pub ended_why: Option<String>,
    /// How many times it started no run because one was still going.
    pub skipped: u32,
    /// When that last happened, and the run that was going then.
    pub skipped_at: Option<i64>,
    pub skipped_for: Option<String>,
}

/// What the supervisor last recorded about the process of a project.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct ProjectProcess {
    pub project: String,
    /// `running` or `restarting`.
    pub state: String,
    pub pid: Option<u32>,
    /// Unix milliseconds.
    pub since: i64,
    /// Why it is restarting, such as `exited with status 1`.
    pub detail: Option<String>,
}

/// Which runs [`Store::runs`] lists. `None` fields let every run through.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct RunFilter<'a> {
    pub project: Option<&'a str>,
    pub flow: Option<&'a str>,
    pub state: Option<RunState>,
    /// Runs created at this time or later, in Unix milliseconds.
    pub since: Option<i64>,
}

impl<'a> RunFilter<'a> {
    pub fn project(self, project: impl Into<Option<&'a str>>) -> Self {
        Self {
            project: project.into(),
            ..self
        }
    }

    pub fn flow(self, flow: impl Into<Option<&'a str>>) -> Self {
        Self {
            flow: flow.into(),
            ..self
        }
    }

    pub fn state(self, state: impl Into<Option<RunState>>) -> Self {
        Self {
            state: state.into(),
            ..self
        }
    }

    /// Only runs created at this moment or later, in Unix milliseconds.
    pub fn since(self, since: impl Into<Option<i64>>) -> Self {
        Self {
            since: since.into(),
            ..self
        }
    }
}

/// What [`Store::prune`] deleted, or would delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct Pruned {
    pub runs: usize,
    pub blobs: usize,
    pub events: usize,
}

/// A run as [`Store::runs`] lists it.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[non_exhaustive]
pub struct RunSummary {
    pub id: String,
    pub project: String,
    pub flow: String,
    /// Unix milliseconds.
    pub created_at: i64,
    /// `None` before the run's first transition.
    pub state: Option<RunState>,
    /// How many instances failed in a run that succeeded, because their task
    /// tolerated it.
    pub tolerated_failures: u32,
    /// Where it comes from, if it ran on another machine.
    pub pulled: Option<Pulled>,
}

/// One change of state of a run or of one of its tasks.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub struct HistoryEntry {
    /// Position in the store; orders entries across tasks.
    pub seq: i64,
    /// `None` for run-level entries.
    pub task: Option<String>,
    pub attempt: u32,
    /// A [`TaskState`] name for task entries, a [`RunState`] name otherwise.
    pub state: String,
    pub reason: Option<String>,
    pub actor: String,
    pub output: Option<String>,
    /// The labels of the data the task handles, or of its output once that
    /// counts.
    pub labels: Vec<String>,
    /// Unix milliseconds.
    pub at: i64,
}

/// Who caused a transition.
#[derive(Clone, Copy)]
pub(crate) struct Actor<'a> {
    pub name: &'a str,
    /// The request of a person that it comes from.
    pub request: Option<i64>,
}

impl<'a> Actor<'a> {
    pub const fn named(name: &'a str) -> Self {
        Self {
            name,
            request: None,
        }
    }
}

pub(crate) struct Transition<'a> {
    pub run_id: &'a str,
    /// `None` for run-level transitions.
    pub task: Option<&'a str>,
    pub attempt: u32,
    pub state: &'a str,
    pub reason: Option<&'a str>,
    pub actor: Actor<'a>,
    pub output: Option<&'a str>,
    pub labels: &'a [String],
}

/// Where runs are kept, to look at them and to ask for changes.
pub struct Store {
    pub(crate) conn: Connection,
    /// The file of the store or the address of its server, `None` for one in memory.
    path: Option<PathBuf>,
    /// Who signs, read once something needs it.
    signer: std::cell::OnceCell<Identity>,
    /// The master key once read or created, see `keys.rs`.
    master: std::cell::OnceCell<Key>,
    /// See [`Store::without_key`].
    keyless: bool,
    /// The blob-id key once opened.
    id_key: std::cell::OnceCell<Key>,
    /// The key of the run read last, and the transaction it was read in.
    last_key: std::cell::RefCell<Option<(u64, String, Key)>>,
}

impl Store {
    /// Opens or creates a store. A store of another format is refused with
    /// [`Error::StoreFormat`] and left untouched. The master key is only
    /// looked for once something needs it, so reading what is not encrypted
    /// works without it.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = path.as_ref();
        let conn = Connection::open(path)?;
        // Checked first, so a refused store is not even switched to WAL.
        schema::prepare(&conn)?;
        conn.set_up()?;
        let in_memory = path.as_os_str().is_empty() || path == Path::new(":memory:");
        Ok(Self {
            conn,
            path: (!in_memory).then(|| path.to_path_buf()),
            master: std::cell::OnceCell::new(),
            keyless: false,
            id_key: std::cell::OnceCell::new(),
            last_key: std::cell::RefCell::new(None),
            signer: std::cell::OnceCell::new(),
        })
    }

    /// Makes `identity` the one that signs what is asked for and the runs that end
    /// through this store, instead of the one of the user.
    pub fn signed_by(self, identity: Identity) -> Self {
        Self {
            signer: identity.into(),
            ..self
        }
    }

    pub(crate) fn signer(&self) -> Result<&Identity, Error> {
        if self.signer.get().is_none() {
            let _ = self.signer.set(Identity::of_user()?);
        }
        self.signer
            .get()
            .ok_or_else(|| Error::Remote("there is no key to sign with".into()))
    }

    /// The store without its master key, as someone who does not have it sees it.
    /// States, times and costs can be read, and parameters, outputs, logs and
    /// reasons cannot.
    pub fn without_key(mut self) -> Self {
        self.keyless = true;
        self
    }

    /// The store's id and its sealed blob-id key, once a master key exists.
    fn store_key_row(&self) -> Result<Option<(String, Vec<u8>)>, Error> {
        Ok(self
            .conn
            .query_row("SELECT store_id, id_key FROM store_keys", params![], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?)
    }

    /// The master key, read from where it is kept, or created with the
    /// store's id and blob-id key the first time a store needs one.
    pub(crate) fn master(&self) -> Result<&Key, Error> {
        if let Some(master) = self.master.get() {
            return Ok(master);
        }
        if self.keyless {
            return Err(Error::Key("only its metadata may be read".into()));
        }
        let master = match self.store_key_row()? {
            Some((store_id, id_key)) => self.find_master(&store_id, &id_key)?,
            None => self.create_master()?,
        };
        Ok(self.master.get_or_init(|| master))
    }

    fn create_master(&self) -> Result<Key, Error> {
        let store_id = ulid::Ulid::generate().to_string();
        let master = Key::random()?;
        let id_key = master.seal(Key::random()?.as_bytes(), keys::STORE_CONTEXT)?;
        let mut location = keys::location(self.path.as_deref(), &store_id)?;
        let mut why = "there is no OS keyring to use".to_owned();
        // A locked keyring waits for its owner to type a password, so it is
        // asked before the store is locked, which would stop every other
        // process meanwhile.
        if let (KeyLocation::Keyring(_), Some(path)) = (&location, self.path.as_deref())
            && let Err(err) = keys::write(&location, &store_id, &master)
        {
            // A keyring can be there and still refuse, such as one locked
            // behind a prompt nobody answers. The file next to the store is
            // the fallback, as on a machine with no keyring at all.
            why = format!("the OS keyring refused it ({err})");
            location = keys::file_location(path, &store_id)?;
        }
        let tx = self.conn.transaction()?;
        // Another process may have created it while this one waited.
        if let Some((other_id, other_key)) = self.store_key_row()? {
            drop(tx); // which undoes it
            if matches!(location, KeyLocation::Keyring(_))
                && let Err(err) = keys::remove(&location)
            {
                tracing::warn!("a key that no store uses stays in {location}: {err}");
            }
            return self.find_master(&other_id, &other_key);
        }
        // The file has one name for every process, so only the one that holds
        // the store writes it.
        if !matches!(location, KeyLocation::Keyring(_)) {
            keys::write(&location, &store_id, &master)?;
        }
        tx.write(
            "INSERT INTO store_keys (id, store_id, id_key) VALUES (1, ?1, ?2)",
            params![store_id, id_key],
        )?;
        tx.commit()?;
        if let KeyLocation::File(path) = &location {
            tracing::warn!(
                "{why}, so the master key of this store is in {}. Back it up with \
                 `vetflow key backup`, since without it the content of the store \
                 cannot be read",
                path.display()
            );
        }
        Ok(master)
    }

    /// Reads the master key and checks it opens the store's blob-id key. A
    /// key left waiting by a rotation that stopped halfway takes over when it
    /// is the one that opens it.
    fn find_master(&self, store_id: &str, id_key: &[u8]) -> Result<Key, Error> {
        let location = keys::location(self.path.as_deref(), store_id)?;
        let opens = |key: &Key| key.open(id_key, keys::STORE_CONTEXT).is_ok();
        let current = keys::read(&location, store_id)?;
        if let Some(key) = current.as_ref().filter(|k| opens(k)) {
            return Ok(key.clone());
        }
        if let Some(next) = keys::read_next(&location, store_id)?.filter(opens) {
            keys::write(&location, store_id, &next)?;
            keys::remove_next(&location)?;
            return Ok(next);
        }
        Err(Error::Key(match current {
            Some(_) => format!(
                "the master key in {location} is not the one of this store, \
                 restore the right one with `vetflow key restore`"
            ),
            None => format!(
                "the master key of this store is not in {location}, \
                 restore it with `vetflow key restore`"
            ),
        }))
    }

    /// Where the master key of this store is kept, `None` before it has one.
    pub fn key_location(&self) -> Result<Option<KeyLocation>, Error> {
        self.store_key_row()?
            .map(|(store_id, _)| keys::location(self.path.as_deref(), &store_id))
            .transpose()
    }

    /// The data key of a run, opened with the master key. A transaction reads it once,
    /// and the next one again, since someone may have shredded it.
    pub(crate) fn run_key(&self, run_id: &str) -> Result<Key, Error> {
        let transaction = self.conn.open_transaction();
        if let (Some(now), Some((then, run, key))) = (transaction, &*self.last_key.borrow())
            && now == *then
            && run == run_id
        {
            return Ok(key.clone());
        }
        let key = self.read_run_key(run_id)?;
        *self.last_key.borrow_mut() = transaction.map(|now| (now, run_id.to_owned(), key.clone()));
        Ok(key)
    }

    fn read_run_key(&self, run_id: &str) -> Result<Key, Error> {
        let sealed: Option<Vec<u8>> = self
            .conn
            .query_row(
                "SELECT key FROM run_keys WHERE run_id = ?1",
                [run_id],
                |r| r.get(0),
            )
            .optional()?;
        let sealed = sealed.ok_or_else(|| Error::RunKeyGone(run_id.into()))?;
        let bytes = self.master()?.open(&sealed, &keys::run_context(run_id))?;
        Key::from_slice(&bytes)
    }

    /// The key that turns an output into its blob id, opened with the master
    /// key.
    pub(crate) fn id_key(&self) -> Result<&Key, Error> {
        if let Some(key) = self.id_key.get() {
            return Ok(key);
        }
        let master = self.master()?;
        let (_, sealed) = self
            .store_key_row()?
            .ok_or_else(|| Error::Key("the store has no master key yet".into()))?;
        let key = Key::from_slice(&master.open(&sealed, keys::STORE_CONTEXT)?)?;
        Ok(self.id_key.get_or_init(|| key))
    }

    /// Writes the master key to `file`, readable only by its owner. An
    /// existing file is never overwritten.
    pub fn backup_key(&self, file: &Path) -> Result<(), Error> {
        let master = self.master()?;
        let (store_id, _) = self
            .store_key_row()?
            .ok_or_else(|| Error::Key("the store has no master key yet".into()))?;
        keys::write_file(file, &store_id, master, false)
    }

    /// Takes the master key back from a backup made by [`Store::backup_key`]
    /// and keeps it where this store looks for it.
    pub fn restore_key(&mut self, file: &Path) -> Result<KeyLocation, Error> {
        let (store_id, id_key) = self
            .store_key_row()?
            .ok_or_else(|| Error::Key("the store has no master key to restore".into()))?;
        let key = keys::read_file(file, &store_id)?
            .ok_or_else(|| Error::Key(format!("{} does not exist", file.display())))?;
        if key.open(&id_key, keys::STORE_CONTEXT).is_err() {
            return Err(Error::Key(format!(
                "the key in {} does not open this store",
                file.display()
            )));
        }
        let location = keys::location(self.path.as_deref(), &store_id)?;
        keys::write(&location, &store_id, &key)?;
        self.master = std::cell::OnceCell::from(key);
        Ok(location)
    }

    /// Replaces the master key with a new one and seals every key in the
    /// store with it again, without touching the data they encrypt. The new
    /// key is kept aside first, so a crash at any point leaves a key that
    /// opens the store.
    pub fn rotate_key(&mut self) -> Result<KeyLocation, Error> {
        let old = self.master()?.clone();
        let (store_id, _) = self
            .store_key_row()?
            .ok_or_else(|| Error::Key("the store has no master key yet".into()))?;
        let location = keys::location(self.path.as_deref(), &store_id)?;
        let new = Key::random()?;
        keys::write_next(&location, &store_id, &new)?;

        let tx = self.conn.transaction()?;
        let id_key: Vec<u8> =
            tx.query_row("SELECT id_key FROM store_keys", params![], |r| r.get(0))?;
        let plain = old.open(&id_key, keys::STORE_CONTEXT)?;
        tx.write(
            "UPDATE store_keys SET id_key = ?1",
            [new.seal(&plain, keys::STORE_CONTEXT)?],
        )?;
        let runs: Vec<(String, Vec<u8>)> = {
            let mut stmt = tx.prepare("SELECT run_id, key FROM run_keys")?;
            let rows = stmt.query_map(params![], |r| Ok((r.get(0)?, r.get(1)?)))?;
            rows.collect::<Result<_, _>>()?
        };
        for (run_id, sealed) in runs {
            let context = keys::run_context(&run_id);
            let plain = old.open(&sealed, &context)?;
            tx.write(
                "UPDATE run_keys SET key = ?2 WHERE run_id = ?1",
                params![run_id, new.seal(&plain, &context)?],
            )?;
        }
        tx.commit()?;

        keys::write(&location, &store_id, &new)?;
        keys::remove_next(&location)?;
        self.master = std::cell::OnceCell::from(new);
        Ok(location)
    }

    /// Creates a run that nobody executes yet. `cause` says what started it.
    pub(crate) fn create_run(
        &mut self,
        project: &str,
        flow: &str,
        params: &Value,
        cause: Option<&str>,
    ) -> Result<String, Error> {
        let master = self.master()?.clone();
        let tx = self.conn.transaction()?;
        let id = insert_run(
            &tx,
            &master,
            &NewRun {
                project,
                flow,
                params,
                cause,
                actor: "scheduler",
                replay: None,
            },
        )?;
        tx.commit()?;
        Ok(id)
    }

    /// Asks for a run of a flow that some running daemon serves, and returns its
    /// id. The run is created here, with its params sealed, and the daemon
    /// executes it at its next look at the store. `actor` is who asks.
    ///
    /// It is [`Error::NotServed`] when no daemon has the flow, and
    /// [`Error::FlowBusy`] when the flow has an unfinished run, unless
    /// `alongside` allows both at the same time.
    pub fn start(
        &mut self,
        project: &str,
        flow: &str,
        params: &Value,
        actor: &str,
        alongside: bool,
    ) -> Result<String, Error> {
        let master = self.master()?.clone();
        // It has the turn to write, so two requests cannot both see that the
        // flow is free.
        let tx = self.conn.transaction()?;
        let served: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM served_flows
                            WHERE project = ?1 AND flow = ?2 AND lease_until > ?3)",
            params![project, flow, now_ms()],
            |r| r.get(0),
        )?;
        if !served {
            return Err(Error::NotServed {
                project: project.into(),
                flow: flow.into(),
            });
        }
        if !alongside && let Some(run) = unfinished_run(&tx, project, flow)? {
            return Err(Error::FlowBusy {
                flow: flow.into(),
                run,
            });
        }
        let actor = format!("user:{actor}");
        let id = insert_run(
            &tx,
            &master,
            &NewRun {
                project,
                flow,
                params,
                cause: Some("started by hand"),
                actor: &actor,
                replay: None,
            },
        )?;
        tx.commit()?;
        Ok(id)
    }

    /// Says until `ttl` from now that the daemon `owner` has these flows, given
    /// as project and name.
    pub(crate) fn serve_flows<'f>(
        &mut self,
        owner: &str,
        flows: impl Iterator<Item = (&'f str, &'f str)>,
        ttl: Duration,
    ) -> Result<(), Error> {
        let now = now_ms();
        let tx = self.conn.transaction()?;
        tx.write("DELETE FROM served_flows WHERE lease_until <= ?1", [now])?;
        for (project, flow) in flows {
            tx.write(
                "INSERT INTO served_flows (project, flow, owner, lease_until)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT (project, flow, owner) DO UPDATE SET lease_until = ?4",
                params![project, flow, owner, now.saturating_add(millis(ttl))],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn stop_serving(&self, owner: &str) -> Result<(), Error> {
        self.conn
            .execute("DELETE FROM served_flows WHERE owner = ?1", [owner])?;
        Ok(())
    }

    /// The flows that running daemons have, by project and name.
    pub fn served_flows(&self) -> Result<Vec<ServedFlow>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT s.project, s.flow,
                    (SELECT MIN(t.due_at) FROM triggers t
                     WHERE t.project = s.project AND t.flow = s.flow)
             FROM served_flows s WHERE s.lease_until > ?1 ORDER BY s.project, s.flow",
        )?;
        let rows = stmt.query_map([now_ms()], |r| {
            Ok(ServedFlow {
                project: r.get(0)?,
                flow: r.get(1)?,
                next_run: r.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Notes the workers that the daemon at `address` has until `ttl` from now. Those it
    /// had before stay with no slots and the time when it last had them.
    pub(crate) fn has_workers(
        &mut self,
        address: SocketAddr,
        present: &[Present],
        ttl: Duration,
    ) -> Result<(), Error> {
        let mut workers: BTreeMap<&str, (BTreeSet<&String>, u32)> = BTreeMap::new();
        for one in present {
            let (takes, slots) = workers.entry(&one.name).or_default();
            takes.extend(&one.takes);
            *slots += 1;
        }
        let address = address.to_string();
        let now = now_ms();
        let tx = self.conn.transaction()?;
        tx.write(
            "UPDATE workers SET slots = 0 WHERE address = ?1",
            [&address],
        )?;
        for (name, (takes, slots)) in workers {
            tx.write(
                "INSERT INTO workers (name, address, takes, slots, seen_at, lease_until)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT (name, address) DO UPDATE
                 SET takes = ?3, slots = ?4, seen_at = ?5, lease_until = ?6",
                params![
                    name,
                    address,
                    json!(takes).to_string(),
                    slots,
                    now,
                    now.saturating_add(millis(ttl))
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The workers that have connected to any daemon, also those that are gone.
    pub fn workers(&self) -> Result<Vec<WorkerEntry>, Error> {
        let mut running: HashMap<String, Vec<String>> = HashMap::new();
        let mut stmt = self.conn.prepare(
            "SELECT t.actor, t.run_id || '/' || t.task FROM active_runs a
             JOIN transitions t ON t.run_id = a.run_id
             WHERE t.state = 'running' AND t.actor LIKE 'worker:%'
               AND t.seq = (SELECT MAX(seq) FROM transitions l
                            WHERE l.run_id = t.run_id AND l.task = t.task)
             ORDER BY t.seq",
        )?;
        let rows = stmt.query_map(params![], |r| Ok((r.get::<String>(0)?, r.get(1)?)))?;
        for row in rows {
            let (actor, task) = row?;
            let name = actor.trim_start_matches("worker:").to_owned();
            running.entry(name).or_default().push(task);
        }
        let retired = self.retired_workers()?;
        let mut stmt = self.conn.prepare(
            "SELECT name, address, takes,
                    CASE WHEN lease_until > ?1 THEN slots ELSE 0 END, seen_at
             FROM workers ORDER BY name, address",
        )?;
        let rows = stmt.query_map([now_ms()], |r| {
            Ok((
                r.get::<String>(0)?,
                r.get(1)?,
                r.get::<String>(2)?,
                r.get(3)?,
                r.get(4)?,
            ))
        })?;
        rows.map(|row| {
            let (name, address, takes, slots, seen_at) = row?;
            Ok(WorkerEntry {
                running: running.get(&name).cloned().unwrap_or_default(),
                retired: retired.contains(&name),
                takes: serde_json::from_str(&takes)?,
                name,
                address,
                slots,
                seen_at,
            })
        })
        .collect()
    }

    pub(crate) fn retired_workers(&self) -> Result<Vec<String>, Error> {
        let mut stmt = self.conn.prepare("SELECT name FROM retired_workers")?;
        let names = stmt.query_map(params![], |r| r.get(0))?;
        Ok(names.collect::<Result<_, _>>()?)
    }

    /// Gives the worker called `name` no more tasks, so that it can be turned off once it
    /// has finished those it has. False when it was retired already.
    pub fn retire_worker(&self, name: &str, actor: &str) -> Result<bool, Error> {
        let retired = self.conn.execute(
            "INSERT INTO retired_workers (name, actor, at) VALUES (?1, ?2, ?3)
             ON CONFLICT DO NOTHING",
            params![name, actor, now_ms()],
        )?;
        Ok(retired > 0)
    }

    /// Gives tasks again to a worker that was retired. False when it was not.
    pub fn return_worker(&self, name: &str) -> Result<bool, Error> {
        let returned = self
            .conn
            .execute("DELETE FROM retired_workers WHERE name = ?1", [name])?;
        Ok(returned > 0)
    }

    /// Notes that a task waits for a worker, since now or since it was first noted.
    pub(crate) fn needs_worker(&self, run_id: &str, task: &str, needs: &str) -> Result<(), Error> {
        self.conn.write(
            "INSERT INTO worker_waits (run_id, task, needs, since) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (run_id, task) DO UPDATE SET needs = ?3",
            params![run_id, task, needs, now_ms()],
        )?;
        Ok(())
    }

    pub(crate) fn has_worker(&self, run_id: &str, task: &str) -> Result<(), Error> {
        self.conn.write(
            "DELETE FROM worker_waits WHERE run_id = ?1 AND task = ?2",
            [run_id, task],
        )?;
        Ok(())
    }

    /// The tasks of a run that wait for a worker, those that have waited longest first.
    pub fn worker_waits(&self, run_id: &str) -> Result<Vec<WorkerWait>, Error> {
        // One that was cancelled while it waited does not wait any more.
        let mut stmt = self.conn.prepare(
            "SELECT task, needs, since FROM worker_waits w
             WHERE run_id = ?1 AND NOT EXISTS
                 (SELECT 1 FROM transitions t
                  WHERE t.run_id = w.run_id AND t.task = w.task AND t.state <> 'pending'
                    AND t.at >= w.since)
             ORDER BY since, task",
        )?;
        let waits = stmt.query_map([run_id], |r| {
            Ok(WorkerWait {
                task: r.get(0)?,
                needs: r.get(1)?,
                since: r.get(2)?,
            })
        })?;
        Ok(waits.collect::<Result<_, _>>()?)
    }

    /// Creates the run that replays the finished run `run_id`, with the same
    /// params, and returns its id. [`Engine::resume`](crate::Engine::resume)
    /// executes it, or a daemon that has the flow.
    pub fn replay(&mut self, run_id: &str, replay: &Replay) -> Result<String, Error> {
        let info = self.run_info(run_id)?;
        if !self.run_state(run_id)?.is_some_and(|s| s.is_terminal()) {
            return Err(Error::RunNotFinished(run_id.into()));
        }
        if let Some(from) = &replay.from
            && !self.task_states(run_id)?.iter().any(|t| t.task == *from)
        {
            return Err(Error::InvalidFlow(format!(
                "run {run_id} has no task `{from}` to replay from"
            )));
        }
        let params = self.params(run_id)?;
        let of = ReplayInfo {
            run: run_id.into(),
            from: replay.from.clone(),
            live: replay.live,
        };
        let master = self.master()?.clone();
        let cause = format!("replay of run {run_id}");
        let tx = self.conn.transaction()?;
        let id = insert_run(
            &tx,
            &master,
            &NewRun {
                project: &info.project,
                flow: &info.flow,
                params: &params,
                cause: Some(&cause),
                actor: "scheduler",
                replay: Some(&of),
            },
        )?;
        tx.commit()?;
        Ok(id)
    }

    /// Takes a free run for `owner` until `ttl` from now. False when another
    /// owner holds it or when the run has finished.
    pub(crate) fn claim_run(
        &self,
        run_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<bool, Error> {
        Ok(self.take_run(run_id, owner, ttl)?
            || (self.free_the_dead()? && self.take_run(run_id, owner, ttl)?))
    }

    /// Frees the runs of the processes of this machine that have died, without
    /// waiting for their leases. Whether there were any.
    pub(crate) fn free_the_dead(&self) -> Result<bool, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT owner FROM active_runs WHERE owner IS NOT NULL AND lease_until > ?1",
        )?;
        let owners = stmt.query_map([now_ms()], |r| r.get::<String>(0))?;
        let owners = owners.collect::<Result<Vec<_>, _>>()?;
        let mut were_any = false;
        for owner in owners.iter().filter(|owner| alive::has_died(owner)) {
            self.conn.execute(
                "UPDATE active_runs SET owner = NULL, lease_until = 0 WHERE owner = ?1",
                [owner],
            )?;
            were_any = true;
        }
        Ok(were_any)
    }

    fn take_run(&self, run_id: &str, owner: &str, ttl: Duration) -> Result<bool, Error> {
        let now = now_ms();
        let taken = self.conn.execute(
            "UPDATE active_runs SET owner = ?2, lease_until = ?3
             WHERE run_id = ?1 AND lease_until <= ?4",
            params![run_id, owner, now.saturating_add(millis(ttl)), now],
        )?;
        if taken == 1 {
            pool::forget(&self.conn, run_id)?;
        }
        Ok(taken == 1)
    }

    /// Extends the lease `owner` holds. False when another owner took the run.
    pub(crate) fn renew_run(
        &self,
        run_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<bool, Error> {
        let renewed = self.conn.execute(
            "UPDATE active_runs SET lease_until = ?3 WHERE run_id = ?1 AND owner = ?2",
            params![run_id, owner, now_ms().saturating_add(millis(ttl))],
        )?;
        Ok(renewed == 1)
    }

    /// Gives a run back so that any process can continue it at once.
    pub(crate) fn release_run(&self, run_id: &str, owner: &str) -> Result<(), Error> {
        let released = self.conn.execute(
            "UPDATE active_runs SET owner = NULL, lease_until = 0 WHERE run_id = ?1 AND owner = ?2",
            [run_id, owner],
        )?;
        if released == 1 {
            pool::forget(&self.conn, run_id)?;
        }
        Ok(())
    }

    /// Records that nobody can go on with a run, and why, unless that is the last thing
    /// said of it. False while a process holds the run, which may be the one that failed
    /// and could not give it back.
    pub(crate) fn mark_stuck(&self, run_id: &str, why: &str) -> Result<bool, Error> {
        // Without the key of the run there is nothing to seal the reason with, and that it
        // is stuck still has to be known.
        let (key, reason) = match self.run_key(run_id) {
            Ok(key) => (key, Some(why)),
            Err(Error::Store(err)) => return Err(Error::Store(err)),
            Err(_) => (Key::random()?, None),
        };
        let tx = self.conn.transaction()?;
        let is_free = tx.execute(
            "UPDATE active_runs SET owner = NULL WHERE run_id = ?1 AND lease_until <= ?2",
            params![run_id, now_ms()],
        )? == 1;
        if !is_free {
            let has_ended = self.run_state(run_id)?.is_some_and(RunState::is_terminal);
            return Ok(has_ended);
        }
        if self.stuck_because(run_id)? == Some(reason.map(Into::into)) {
            return Ok(true);
        }
        let stuck = Transition {
            run_id,
            task: None,
            attempt: 0,
            state: RunState::Stuck.as_str(),
            reason,
            actor: Actor::named("scheduler"),
            output: None,
            labels: &[],
        };
        append(&tx, &key, &stuck, &[])?;
        tx.commit()?;
        Ok(true)
    }

    /// Why a run is stuck, `None` when it is not.
    fn stuck_because(&self, run_id: &str) -> Result<Option<Option<String>>, Error> {
        let history = self.history(run_id)?;
        let last = history.into_iter().rfind(|entry| entry.task.is_none());
        Ok(last
            .filter(|entry| entry.state == RunState::Stuck.as_str())
            .map(|entry| entry.reason))
    }

    /// The id of the newest request for a run that nobody has applied, 0 without one.
    pub(crate) fn newest_request(&self, run_id: &str) -> Result<i64, Error> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(MAX(id), 0) FROM controls WHERE run_id = ?1 AND applied_at IS NULL",
            [run_id],
            |r| r.get(0),
        )?)
    }

    /// Cancels a run that cannot go on, when someone has asked for it. Says whether it did.
    /// The process that has a run does it otherwise, which needs the flow it began with.
    pub(crate) fn cancel_stuck(&mut self, run_id: &str) -> Result<bool, Error> {
        let whole_run = |request: &StoredRequest| {
            request.request.task.is_none() && request.request.action.starts_with("cancel")
        };
        let asked = requests(&self.conn, run_id, "AND applied_at IS NULL")?;
        let Some((id, request)) = asked.iter().find(|(_, request)| whole_run(request)) else {
            return Ok(false);
        };
        let owner = ulid::Ulid::generate().to_string();
        if !self.claim_run(run_id, &owner, Duration::from_secs(30))? {
            return Ok(false);
        }
        self.take_controls(run_id, &owner)?;
        let name = format!("user:{}", request.request.actor);
        let cancelled = Transition {
            run_id,
            task: None,
            attempt: 0,
            state: RunState::Cancelled.as_str(),
            reason: Some("run cancelled"),
            actor: Actor {
                name: &name,
                request: Some(*id),
            },
            output: None,
            labels: &[],
        };
        let tasks = self.task_states(run_id)?;
        let unfinished: Vec<Transition<'_>> = tasks
            .iter()
            .filter(|task| task.state.is_unfinished())
            .map(|task| Transition {
                task: Some(&task.task),
                attempt: task.attempt,
                state: TaskState::Cancelled.as_str(),
                ..cancelled
            })
            .collect();
        self.record_all(run_id, &unfinished, &owner)?;
        self.finish_run(&cancelled, &owner)
    }

    /// The name of the trigger of a schedule, which tells apart two of a flow
    /// that only differ in their params without showing them.
    pub(crate) fn trigger_name(&self, schedule: &Schedule) -> Result<String, Error> {
        let params = schedule.run_params();
        if params.as_object().is_some_and(|params| params.is_empty()) {
            return Ok(schedule.name().to_owned());
        }
        // The key that the hash needs exists from the first time it is asked for.
        self.master()?;
        let hash = blake3::keyed_hash(self.id_key()?.as_bytes(), params.to_string().as_bytes());
        Ok(format!("{} {}", schedule.name(), &hash.to_hex()[..16]))
    }

    /// Makes the stored triggers of a flow match its schedules. Known ones keep
    /// their due time, so an overdue one still fires, and what they have done so
    /// far. One that ended goes on again when what it is declared with now says so,
    /// except when a task ended it.
    pub(crate) fn sync_triggers(
        &mut self,
        project: &str,
        flow: &str,
        declared: &[Trigger<'_>],
    ) -> Result<(), Error> {
        let tx = self.conn.transaction()?;
        let keep: Vec<&str> = declared.iter().map(|t| t.name.as_str()).collect();
        tx.write(
            "DELETE FROM triggers WHERE project = ?1 AND flow = ?2
             AND name NOT IN (SELECT value FROM json_each(?3))",
            params![project, flow, serde_json::to_string(&keep)?],
        )?;
        for Trigger {
            name,
            title,
            next,
            waits,
            ends,
            files,
        } in declared
        {
            let is_new = tx.execute(
                "INSERT INTO triggers (project, flow, name, title, seen, seen_event)
                 VALUES (?1, ?2, ?3, ?4, (SELECT COALESCE(MAX(seq), 0) FROM transitions),
                         (SELECT COALESCE(MAX(seq), 0) FROM events))
                 ON CONFLICT DO NOTHING",
                params![project, flow, name, title],
            )? > 0;
            if is_new {
                files::note_seen(&tx, [project, flow, name], files)?;
            }
            tx.write(
                "UPDATE triggers SET wanted = ?4
                 WHERE project = ?1 AND flow = ?2 AND name = ?3",
                params![project, flow, name, ends.successes],
            )?;
            let state = trigger_state(&tx, project, flow, name)?;
            let next = match state {
                Some(TriggerState { due: Some(due), .. }) => Next::At(due),
                Some(state) if *waits && state.started > 0 => Next::Waiting,
                _ => *next,
            };
            settle_trigger(&tx, [project, flow, name], next, ends)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// When a trigger fires next, `None` when it ended or still waits for the runs
    /// of its `anchor`. `first` is when it would for the first time after now, for
    /// one that someone began again.
    pub(crate) fn trigger_due(
        &mut self,
        [project, flow, name]: [&str; 3],
        first: Next,
        anchor: Option<&Anchor<'_>>,
        ends: &Ends,
    ) -> Result<Option<i64>, Error> {
        let Some(trigger) = trigger_state(&self.conn, project, flow, name)? else {
            return Ok(None);
        };
        if trigger.due.is_some() || trigger.ended {
            return Ok(trigger.due);
        }
        // One that waits for its own flow has a first time of its own, and only
        // waits once it has started a run.
        match anchor {
            Some(anchor) if first == Next::Waiting || trigger.started > 0 => {
                self.look_for_runs([project, flow, name], &trigger, anchor, ends)?;
            }
            _ => settle_trigger(&self.conn, [project, flow, name], first, ends)?,
        }
        Ok(trigger_state(&self.conn, project, flow, name)?.and_then(|t| t.due))
    }

    /// Adds the runs that ended since the last look to those a trigger waits for,
    /// and sets when it fires once they are enough.
    fn look_for_runs(
        &mut self,
        [project, flow, name]: [&str; 3],
        trigger: &TriggerState,
        anchor: &Anchor<'_>,
        ends: &Ends,
    ) -> Result<(), Error> {
        let mut runs = trigger.after_runs.clone();
        // One view of the store for both queries. It is closed before writing,
        // since a reader cannot become a writer once someone else has written.
        let tx = self.conn.read_transaction()?;
        let newest: i64 = tx.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM transitions",
            params![],
            |r| r.get(0),
        )?;
        let mut ended = tx.prepare(
            "SELECT t.seq, t.run_id, t.state, t.at
             FROM transitions t JOIN runs r ON r.id = t.run_id
             WHERE t.seq > ?1 AND t.task IS NULL AND r.project = ?2 AND r.flow = ?3
               AND r.replay_of IS NULL AND r.pulled_at IS NULL
             ORDER BY t.seq",
        )?;
        let mut rows = ended.query(params![trigger.seen, anchor.project, anchor.flow])?;
        let (mut seen, mut due) = (newest, None);
        while let Some(row) = rows.next()? {
            let state: RunState = parse(&row.get::<String>(2)?)?;
            if !anchor.outcome.matches(state) {
                continue;
            }
            runs.push(row.get(1)?);
            if runs.len() >= anchor.count {
                let at: i64 = row.get(3)?;
                due = Some(at.saturating_add(millis(anchor.delay)));
                seen = row.get(0)?;
                break;
            }
        }
        drop(rows);
        drop(ended);
        drop(tx);
        // Written now and then without news, so that the next look is short.
        if due.is_none() && runs == trigger.after_runs && seen - trigger.seen < LOOK_BACK {
            return Ok(());
        }
        let tx = self.conn.transaction()?;
        let moved = tx.execute(
            "UPDATE triggers SET seen = ?4, after_runs = ?5
             WHERE project = ?1 AND flow = ?2 AND name = ?3 AND seen = ?6 AND due_at IS NULL",
            params![
                project,
                flow,
                name,
                seen,
                serde_json::to_string(&runs)?,
                trigger.seen
            ],
        )?;
        if let (1, Some(due)) = (moved, due) {
            settle_trigger(&tx, [project, flow, name], Next::At(due), ends)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The runs that a trigger waited for to come due.
    pub(crate) fn after_runs(
        &self,
        project: &str,
        flow: &str,
        name: &str,
    ) -> Result<Vec<String>, Error> {
        let trigger = trigger_state(&self.conn, project, flow, name)?;
        Ok(trigger.map(|t| t.after_runs).unwrap_or_default())
    }

    /// Ends the schedule that started a run, because its `task` said so. Does
    /// nothing for a run that no schedule started.
    pub(crate) fn end_schedule_of(&self, run_id: &str, task: &str) -> Result<(), Error> {
        self.conn.write(
            "UPDATE triggers SET due_at = NULL, ended_at = ?2, ended_why = ?3
             WHERE ended_at IS NULL AND (project, flow, name) =
                   (SELECT r.project, r.flow, a.trigger
                    FROM active_runs a JOIN runs r ON r.id = a.run_id WHERE r.id = ?1)",
            params![
                run_id,
                now_ms(),
                format!("{ENDED_BY_TASK}`{task}` of run {run_id}")
            ],
        )?;
        Ok(())
    }

    /// Every schedule of the flows that some process has served, those that
    /// ended too.
    pub fn schedules(&self) -> Result<Vec<ScheduleEntry>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT project, flow, title, due_at, started, succeeded, ended_at, ended_why,
                    skipped, skipped_at, skipped_for
             FROM triggers ORDER BY project, flow, title, name",
        )?;
        let rows = stmt.query_map(params![], |r| {
            Ok(ScheduleEntry {
                project: r.get(0)?,
                flow: r.get(1)?,
                schedule: r.get(2)?,
                next_run: r.get(3)?,
                started: r.get(4)?,
                succeeded: r.get(5)?,
                ended_at: r.get(6)?,
                ended_why: r.get(7)?,
                skipped: r.get(8)?,
                skipped_at: r.get(9)?,
                skipped_for: r.get(10)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Begins the schedules of a flow that ended again, counting its runs from
    /// zero, and returns how many there were. One whose last day has passed
    /// ends again at once.
    pub fn restart_schedules(&self, project: &str, flow: &str) -> Result<usize, Error> {
        Ok(self.conn.execute(
            "UPDATE triggers SET started = 0, succeeded = 0, ended_at = NULL, ended_why = NULL,
                    after_runs = '[]', seen = (SELECT COALESCE(MAX(seq), 0) FROM transitions),
                    seen_event = (SELECT COALESCE(MAX(seq), 0) FROM events)
             WHERE project = ?1 AND flow = ?2 AND ended_at IS NOT NULL",
            [project, flow],
        )?)
    }

    /// Fires one occurrence and moves the trigger to `next`. A waiting occurrence
    /// leaves the trigger as it is, so it fires again on the next check.
    pub(crate) fn fire_trigger(&mut self, occurrence: &Occurrence<'_>) -> Result<Fired, Error> {
        let Occurrence {
            project,
            flow,
            name,
            arrived,
            cause,
            next,
            params,
            overlap,
            ends,
            forgets_runs,
        } = *occurrence;
        let master = self.master()?.clone();
        let tx = self.conn.transaction()?;
        let in_the_way = match overlap {
            Overlap::Allow => None,
            _ => unfinished_run(&tx, project, flow)?,
        };
        let busy = in_the_way.is_some();
        if busy && overlap == Overlap::Wait {
            return Ok(Fired::Waiting);
        }
        let (due, event) = match arrived {
            Arrived::Due(at) => (at, None),
            Arrived::Event { seq, at } => {
                let new: bool = tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM triggers WHERE project = ?1 AND flow = ?2
                                    AND name = ?3 AND seen_event < ?4)",
                    params![project, flow, name, seq],
                    |r| r.get(0),
                )?;
                if !new {
                    return Ok(Fired::Taken);
                }
                // It makes the trigger due now, unless that had ended by then.
                settle_trigger(&tx, [project, flow, name], Next::At(at), ends)?;
                (at, Some(seq))
            }
            Arrived::Files {
                settled,
                present,
                at,
            } => {
                if !files::note_seen(&tx, [project, flow, name], settled)? {
                    return Ok(Fired::Taken);
                }
                files::forget_others(&tx, [project, flow, name], present)?;
                settle_trigger(&tx, [project, flow, name], Next::At(at), ends)?;
                (at, None)
            }
        };
        let moved = tx.execute(
            "UPDATE triggers SET due_at = NULL, started = started + ?5, after_runs = '[]',
                    seen = CASE WHEN ?6 = 1 THEN (SELECT COALESCE(MAX(seq), 0) FROM transitions) ELSE seen END,
                    seen_event = COALESCE(?7, seen_event)
             WHERE project = ?1 AND flow = ?2 AND name = ?3 AND due_at = ?4",
            params![project, flow, name, due, !busy, forgets_runs, event],
        )?;
        if moved == 0 {
            // Keeps why it ended, if it did just now.
            tx.commit()?;
            return Ok(Fired::Taken);
        }
        settle_trigger(&tx, [project, flow, name], next, ends)?;
        if let Some(run) = in_the_way {
            tx.write(
                "UPDATE triggers SET skipped = skipped + 1, skipped_at = ?4, skipped_for = ?5
                 WHERE project = ?1 AND flow = ?2 AND name = ?3",
                params![project, flow, name, now_ms(), run],
            )?;
            tx.commit()?;
            return Ok(Fired::Skipped);
        }
        let id = insert_run(
            &tx,
            &master,
            &NewRun {
                project,
                flow,
                params,
                cause: Some(cause),
                actor: "scheduler",
                replay: None,
            },
        )?;
        tx.write(
            "UPDATE active_runs SET trigger = ?2 WHERE run_id = ?1",
            [&id, name],
        )?;
        if let Some(event) = event {
            events::note_run(&tx, event, &id)?;
        }
        tx.commit()?;
        Ok(Fired::Started(id))
    }

    /// Unfinished runs of a project nobody executes, oldest first, with their
    /// flow. A paused run, or one that waits for a person, shows up again once
    /// a request for it arrives, such as a resume or a decision, one that waits for
    /// an event once that comes, or once it can no longer, and one that asks from time
    /// to time once it is time to ask.
    pub(crate) fn free_runs(&self, project: &str) -> Result<Vec<(String, String)>, Error> {
        let wait_is_over = events::wait_is_over();
        let is_time = asks::IS_TIME;
        let mut stmt = self.conn.prepare(&format!(
            "SELECT a.run_id, r.flow FROM active_runs a JOIN runs r ON r.id = a.run_id
             WHERE a.lease_until <= ?1 AND r.project = ?2
               AND (
                 EXISTS (SELECT 1 FROM controls c
                         WHERE c.run_id = a.run_id AND c.applied_at IS NULL)
                 OR CASE (SELECT t.state FROM transitions t
                          WHERE t.run_id = a.run_id AND t.task IS NULL
                          ORDER BY t.seq DESC LIMIT 1)
                    WHEN 'paused' THEN FALSE
                    WHEN 'waiting' THEN
                      EXISTS (SELECT 1 FROM event_waits w
                              WHERE w.run_id = a.run_id AND {wait_is_over})
                      OR EXISTS (SELECT 1 FROM asks k
                                 WHERE k.run_id = a.run_id AND {is_time})
                    ELSE TRUE END)
             ORDER BY a.run_id"
        ))?;
        let rows = stmt.query_map(params![now_ms(), project], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Records the last transition of a run and forgets its lease, both or
    /// neither. False when `owner` no longer holds the run.
    pub(crate) fn finish_run(&mut self, last: &Transition<'_>, owner: &str) -> Result<bool, Error> {
        let key = self.run_key(last.run_id)?;
        let tx = self.conn.transaction()?;
        if last.state == RunState::Succeeded.as_str() {
            count_success(&tx, last.run_id, owner)?;
        }
        let closed = tx.execute(
            "DELETE FROM active_runs WHERE run_id = ?1 AND owner = ?2",
            [last.run_id, owner],
        )?;
        if closed == 0 {
            return Ok(false);
        }
        append(&tx, &key, last, &[])?;
        // A run that ended has ended, also where there is no key to sign with.
        match self.signer() {
            Ok(signer) => sign_end(&tx, last.run_id, signer)?,
            Err(err) => tracing::warn!(run = last.run_id, "its end is not signed: {err}"),
        }
        tx.commit()?;
        Ok(true)
    }

    pub fn run_info(&self, run_id: &str) -> Result<RunInfo, Error> {
        self.conn
            .query_row(
                "SELECT project, flow, replay_of, replay_from, replay_live, pulled_from, pulled_at
                 FROM runs WHERE id = ?1",
                [run_id],
                |r| {
                    Ok(RunInfo {
                        project: r.get(0)?,
                        flow: r.get(1)?,
                        replay: replay_at(r, 2)?,
                        pulled: pulled_at(r, 5)?,
                    })
                },
            )
            .optional()?
            .ok_or_else(|| Error::RunNotFound(run_id.into()))
    }

    /// The params a run was started with, opened with its key.
    pub fn params(&self, run_id: &str) -> Result<Value, Error> {
        let sealed: Option<Vec<u8>> = self
            .conn
            .query_row("SELECT params FROM runs WHERE id = ?1", [run_id], |r| {
                r.get(0)
            })
            .optional()?;
        let sealed = sealed.ok_or_else(|| Error::RunNotFound(run_id.into()))?;
        let params = self.run_key(run_id)?.open(&sealed, PARAMS_CONTEXT)?;
        Ok(serde_json::from_slice(&params)?)
    }

    /// The runs of a flow with their states, oldest first, replays aside.
    pub(crate) fn own_runs(
        &self,
        project: &str,
        flow: &str,
    ) -> Result<Vec<(String, RunState)>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT r.id, (SELECT t.state FROM transitions t
                           WHERE t.run_id = r.id AND t.task IS NULL
                           ORDER BY t.seq DESC LIMIT 1)
             FROM runs r WHERE r.project = ?1 AND r.flow = ?2 AND r.replay_of IS NULL
               AND r.pulled_at IS NULL
             ORDER BY r.id",
        )?;
        let rows = stmt.query_map([project, flow], |r| {
            Ok((r.get::<String>(0)?, r.get::<String>(1)?))
        })?;
        rows.map(|row| {
            let (id, state) = row?;
            Ok((id, parse(&state)?))
        })
        .collect()
    }

    /// Whether the content of a run can be read here, and why not.
    pub fn content(&self, run_id: &str) -> Result<Content, Error> {
        self.run_info(run_id)?;
        match self.run_key(run_id) {
            Ok(_) => Ok(Content::Readable),
            Err(Error::RunKeyGone(_)) => Ok(Content::Shredded),
            Err(Error::Key(why)) => Ok(Content::NoKey(why)),
            Err(err) => Err(err),
        }
    }

    /// Destroys the key of a finished run, so its content can never be read
    /// again, here or in any copy of the store made from now on, while its
    /// metadata and its history stay and still verify. A cache entry that
    /// points at its outputs becomes a miss. False when it was shredded
    /// already.
    ///
    /// SQLite overwrites the deleted key and the write-ahead log is emptied
    /// at once, so the key does not stay in the file.
    /// Limit: a copy of the store made before, together with the master key,
    /// still opens it, and when another connection is reading at that moment
    /// the old page stays in the write-ahead log until a later checkpoint.
    pub fn shred(&mut self, run_id: &str) -> Result<bool, Error> {
        self.run_info(run_id)?;
        self.conn.for_good(|| self.delete_finished_key(run_id))
    }

    /// Deletes the key of `run_id` if the run has finished, in one write
    /// transaction so a retry cannot reopen it in between.
    fn delete_finished_key(&self, run_id: &str) -> Result<bool, Error> {
        let tx = self.conn.transaction()?;
        let finished = run_state(&tx, run_id)?.is_some_and(RunState::is_terminal);
        let active: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM active_runs WHERE run_id = ?1)",
            [run_id],
            |r| r.get(0),
        )?;
        if !finished || active {
            return Err(Error::RunNotFinished(run_id.into()));
        }
        let deleted = tx.execute("DELETE FROM run_keys WHERE run_id = ?1", [run_id])?;
        events::delete_of_run(&tx, run_id)?;
        tx.commit()?;
        Ok(deleted > 0)
    }

    /// Full id of the only run whose id starts with `prefix`, ignoring case.
    pub fn resolve_run(&self, prefix: &str) -> Result<String, Error> {
        let prefix = prefix.to_ascii_uppercase();
        if prefix.is_empty() || !prefix.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(Error::RunNotFound(prefix));
        }
        let mut stmt = self
            .conn
            .prepare("SELECT id FROM runs WHERE id >= ?1 AND id < ?1 || '~' LIMIT 2")?;
        let ids: Vec<String> = stmt
            .query_map([&prefix], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        match ids.as_slice() {
            [id] => Ok(id.clone()),
            [] => Err(Error::RunNotFound(prefix)),
            _ => Err(Error::AmbiguousRun(prefix)),
        }
    }

    /// Up to `limit` runs that pass `filter`, newest first.
    pub fn runs(&self, limit: u32, filter: RunFilter<'_>) -> Result<Vec<RunSummary>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT id, project, flow, created_at, state,
                    CASE state WHEN 'succeeded' THEN
                        (SELECT COUNT(*) FROM transitions t
                         WHERE t.run_id = id AND t.state = 'failed'
                           AND t.seq = (SELECT MAX(seq) FROM transitions
                                        WHERE run_id = t.run_id AND task = t.task))
                    ELSE 0 END,
                    pulled_from, pulled_at
             FROM (
                 SELECT r.id, r.project, r.flow, r.created_at, r.pulled_from, r.pulled_at,
                        (SELECT state FROM transitions t WHERE t.run_id = r.id AND t.task IS NULL
                         ORDER BY seq DESC LIMIT 1) AS state
                 FROM runs r
                 WHERE (r.project = ?2 OR ?2 IS NULL) AND (r.flow = ?3 OR ?3 IS NULL)
                   AND (r.created_at >= ?5 OR ?5 IS NULL)
             ) AS known
             WHERE state = ?4 OR ?4 IS NULL
             ORDER BY id DESC LIMIT ?1",
        )?;
        let state = filter.state.map(RunState::as_str);
        let query = params![limit, filter.project, filter.flow, state, filter.since];
        let rows = stmt.query_map(query, |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get::<Option<String>>(4)?,
                r.get(5)?,
                pulled_at(r, 6)?,
            ))
        })?;
        rows.map(|row| {
            let (id, project, flow, created_at, state, tolerated_failures, pulled) = row?;
            Ok(RunSummary {
                id,
                project,
                flow,
                created_at,
                state: state.as_deref().map(parse).transpose()?,
                tolerated_failures,
                pulled,
            })
        })
        .collect()
    }

    /// Deletes finished runs created before `before`, in Unix milliseconds, with
    /// their history, steps, logs, requests, keys, outputs and the cache entries
    /// that point at their outputs, and the events sent before then. With `dry_run` it only counts.
    pub fn prune(&mut self, before: i64, dry_run: bool) -> Result<Pruned, Error> {
        let tx = self.conn.transaction()?;
        // Emptied first in case an earlier call left rows behind.
        tx.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS pruned_runs (id TEXT PRIMARY KEY);
             DELETE FROM pruned_runs;",
        )?;
        tx.write(
            "INSERT INTO pruned_runs
             SELECT r.id FROM runs r
             WHERE r.created_at < ?1
               AND r.id NOT IN (SELECT run_id FROM active_runs)
               AND (SELECT state FROM transitions t WHERE t.run_id = r.id AND t.task IS NULL
                    ORDER BY seq DESC LIMIT 1) IN ('succeeded', 'failed', 'cancelled')",
            [before],
        )?;
        tx.execute_batch(PRUNE_INDEXES)?;
        // A cache entry whose newest copy was in a deleted run goes with it.
        // What points at another table goes before it.
        tx.execute_batch(
            "DELETE FROM cache WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM verdicts WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM steps WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM transitions WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM controls WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM logs WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM budgets WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM dependencies WHERE run_id IN (SELECT id FROM pruned_runs);
             DELETE FROM run_keys WHERE run_id IN (SELECT id FROM pruned_runs);",
        )?;
        let blobs = tx.execute(
            "DELETE FROM blobs WHERE run_id IN (SELECT id FROM pruned_runs)",
            params![],
        )?;
        let runs = tx.execute(
            "DELETE FROM runs WHERE id IN (SELECT id FROM pruned_runs)",
            params![],
        )?;
        tx.execute_batch(
            "DROP INDEX prune_cache;
             DROP INDEX prune_controls;
             DROP INDEX prune_steps;
             DROP INDEX prune_transitions;
             DROP INDEX prune_verdicts;",
        )?;
        let events = tx.execute("DELETE FROM events WHERE at < ?1", [before])?;
        if dry_run {
            drop(tx); // which undoes it
        } else {
            tx.commit()?;
        }
        Ok(Pruned {
            runs,
            blobs,
            events,
        })
    }

    /// Registers a project, or replaces how an already registered one starts.
    pub fn register_project(
        &self,
        name: &str,
        folder: &Path,
        command: &[String],
    ) -> Result<(), Error> {
        let folder = folder
            .to_str()
            .ok_or_else(|| Error::Corrupt(format!("folder is not UTF-8: {}", folder.display())))?;
        self.conn.write(
            "INSERT INTO registered_projects (name, folder, command, registered_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (name) DO UPDATE
             SET folder = ?2, command = ?3, registered_at = ?4",
            params![name, folder, serde_json::to_string(command)?, now_ms()],
        )?;
        Ok(())
    }

    /// Forgets a registered project. False when it was not registered.
    pub fn unregister_project(&self, name: &str) -> Result<bool, Error> {
        let removed = self
            .conn
            .execute("DELETE FROM registered_projects WHERE name = ?1", [name])?;
        Ok(removed == 1)
    }

    pub fn registered_projects(&self) -> Result<Vec<RegisteredProject>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT name, folder, command, registered_at FROM registered_projects ORDER BY name",
        )?;
        let rows = stmt.query_map(params![], |r| {
            Ok((
                r.get::<String>(0)?,
                r.get::<String>(1)?,
                r.get::<String>(2)?,
                r.get(3)?,
            ))
        })?;
        rows.map(|row| {
            let (name, folder, command, registered_at) = row?;
            Ok(RegisteredProject {
                name,
                folder: PathBuf::from(folder),
                command: serde_json::from_str(&command)?,
                registered_at,
            })
        })
        .collect()
    }

    /// Becomes the supervisor of this store, or stays it, until `ttl` from
    /// now. False while another owner holds an unexpired lease.
    pub fn claim_supervisor(&self, owner: &str, ttl: Duration) -> Result<bool, Error> {
        let now = now_ms();
        let taken = self.conn.execute(
            "INSERT INTO supervisor (id, owner, lease_until) VALUES (1, ?1, ?2)
             ON CONFLICT (id) DO UPDATE SET owner = ?1, lease_until = ?2
             WHERE supervisor.owner = ?1 OR supervisor.lease_until <= ?3",
            params![owner, now.saturating_add(millis(ttl)), now],
        )?;
        Ok(taken == 1)
    }

    pub fn supervised(&self) -> Result<bool, Error> {
        Ok(self.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM supervisor WHERE lease_until > ?1)",
            [now_ms()],
            |r| r.get(0),
        )?)
    }

    pub fn set_project_process(
        &self,
        project: &str,
        state: &str,
        pid: Option<u32>,
        detail: Option<&str>,
    ) -> Result<(), Error> {
        self.conn.write(
            "INSERT INTO project_processes (project, state, pid, since, detail)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (project) DO UPDATE
             SET state = ?2, pid = ?3, since = ?4, detail = ?5",
            params![project, state, pid, now_ms(), detail],
        )?;
        Ok(())
    }

    pub fn clear_project_process(&self, project: &str) -> Result<(), Error> {
        self.conn.write(
            "DELETE FROM project_processes WHERE project = ?1",
            [project],
        )?;
        Ok(())
    }

    pub fn project_process(&self, project: &str) -> Result<Option<ProjectProcess>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT project, state, pid, since, detail FROM project_processes
                 WHERE project = ?1",
                [project],
                |r| {
                    Ok(ProjectProcess {
                        project: r.get(0)?,
                        state: r.get(1)?,
                        pid: r.get(2)?,
                        since: r.get(3)?,
                        detail: r.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    /// When the next schedule of a project fires, if it has any.
    pub fn next_schedule(&self, project: &str) -> Result<Option<i64>, Error> {
        Ok(self.conn.query_row(
            "SELECT MIN(due_at) FROM triggers WHERE project = ?1",
            [project],
            |r| r.get(0),
        )?)
    }

    /// Every transition of a run, in the order it happened. Without the
    /// run's key the reasons are `None`, as [`Store::content`] tells.
    pub fn history(&self, run_id: &str) -> Result<Vec<HistoryEntry>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, task, attempt, state, reason, actor, output, labels, at
             FROM transitions WHERE run_id = ?1 ORDER BY seq",
        )?;
        let mut rows = stmt.query([run_id])?;
        let mut opener = TextOpener::or_metadata_only(self, run_id);
        let mut history = Vec::new();
        while let Some(r) = rows.next()? {
            let sealed: Option<Vec<u8>> = r.get(4)?;
            let reason = opener.open(sealed.as_deref(), REASON_CONTEXT)?;
            let labels: Option<String> = r.get(7)?;
            history.push(HistoryEntry {
                seq: r.get(0)?,
                task: r.get(1)?,
                attempt: r.get(2)?,
                state: r.get(3)?,
                reason,
                actor: r.get(5)?,
                output: r.get(6)?,
                labels: labels.map_or(Ok(Vec::new()), |l| serde_json::from_str(&l))?,
                at: r.get(8)?,
            });
        }
        Ok(history)
    }

    pub(crate) fn add_logs(&mut self, run_id: &str, lines: &[LogLine]) -> Result<(), Error> {
        let key = self.run_key(run_id)?;
        let tx = self.conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO logs (run_id, task, attempt, line, at) VALUES (?1, ?2, ?3, ?4, ?5)",
            )?;
            for l in lines {
                let line = key.seal(l.line.as_bytes(), LOG_CONTEXT)?;
                stmt.write(params![run_id, l.task, l.attempt, line, l.at])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Log lines of a task, oldest first. `attempt` keeps one attempt and `after`
    /// only the lines after that `seq`, which is how a reader follows a log.
    pub fn logs(
        &self,
        run_id: &str,
        task: &str,
        attempt: Option<u32>,
        after: i64,
    ) -> Result<Vec<LogEntry>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, attempt, line, at FROM logs
             WHERE run_id = ?1 AND task = ?2 AND seq > ?3
               AND (attempt = ?4 OR ?4 IS NULL)
             ORDER BY seq",
        )?;
        let mut rows = stmt.query(params![run_id, task, after, attempt])?;
        let mut opener = TextOpener::new(self, run_id);
        let mut entries = Vec::new();
        while let Some(r) = rows.next()? {
            let sealed: Vec<u8> = r.get(2)?;
            entries.push(LogEntry {
                seq: r.get(0)?,
                attempt: r.get(1)?,
                line: opener.open(Some(&sealed), LOG_CONTEXT)?.unwrap_or_default(),
                at: r.get(3)?,
            });
        }
        Ok(entries)
    }

    /// Stores a step of `task` while `owner` still holds the run. The next
    /// transition of the run covers it in the hash chain.
    pub(crate) fn add_step(
        &self,
        run_id: &str,
        task: &str,
        step: &NewStep,
        owner: &str,
    ) -> Result<(), Error> {
        let key = self.run_key(run_id)?;
        let request = key.seal(step.call.request.as_bytes(), REQUEST_CONTEXT)?;
        let (answer, error) = match &step.result {
            Ok(answer) => {
                let answer = Zeroizing::new(answer.to_string());
                (seal_text(&key, Some(&answer), ANSWER_CONTEXT)?, None)
            }
            Err(error) => (None, seal_text(&key, Some(error), STEP_ERROR_CONTEXT)?),
        };
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, run_id, owner)?;
        tx.write(
            "INSERT INTO steps (run_id, task, attempt, name, nth, request, answer, error,
                                started_at, took_ms, input_tokens, output_tokens, cost)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                run_id,
                task,
                step.attempt,
                step.call.step,
                step.call.nth,
                request,
                answer,
                error,
                step.started_at,
                step.took_ms,
                step.usage.map(|u| u.input_tokens),
                step.usage.map(|u| u.output_tokens),
                step.usage.and_then(|u| u.cost),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// The answers that the next attempt of `task` can take instead of
    /// calling again, which are those since its last rejected output. In a
    /// replay, those of the old run at the same point come with them, and the
    /// calls that only failed there with their error.
    pub(crate) fn recorded_answers(
        &self,
        run_id: &str,
        task: &str,
    ) -> Result<HashMap<Call, Result<Value, String>>, Error> {
        // Most tasks have none, and this asks for them once and not four times.
        let may_have: bool = self.conn.query_row(
            "SELECT replay_of IS NOT NULL
                    OR EXISTS (SELECT 1 FROM steps WHERE run_id = ?1 AND task = ?2)
             FROM runs WHERE id = ?1",
            [run_id, task],
            |r| r.get(0),
        )?;
        if !may_have {
            return Ok(HashMap::new());
        }
        let round = self.rejected_attempts(run_id, task)?.len();
        let mut answers = match self.run_info(run_id)?.replay {
            Some(replay) => self.answers_of_round(&replay.run, task, round)?,
            None => HashMap::new(),
        };
        let own = self.own_answers(run_id, task, round)?;
        answers.extend(own.into_iter().filter(|(_, result)| result.is_ok()));
        Ok(answers)
    }

    /// Like `recorded_answers` without those of the run that it replays.
    pub(crate) fn own_recorded_answers(
        &self,
        run_id: &str,
        task: &str,
    ) -> Result<HashMap<Call, Result<Value, String>>, Error> {
        let round = self.rejected_attempts(run_id, task)?.len();
        self.own_answers(run_id, task, round)
    }

    /// What the calls of `task` answered between its rejection number `round`
    /// and the next one. A replay has the answers of the run it replays too.
    fn answers_of_round(
        &self,
        run_id: &str,
        task: &str,
        round: usize,
    ) -> Result<HashMap<Call, Result<Value, String>>, Error> {
        let mut answers = match self.run_info(run_id)?.replay {
            Some(replay) => self.answers_of_round(&replay.run, task, round)?,
            None => HashMap::new(),
        };
        answers.extend(self.own_answers(run_id, task, round)?);
        Ok(answers)
    }

    /// The attempts of `task` whose output was rejected, oldest first.
    fn rejected_attempts(&self, run_id: &str, task: &str) -> Result<Vec<u32>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT attempt FROM verdicts
             WHERE run_id = ?1 AND task = ?2 AND passed = 0 ORDER BY attempt",
        )?;
        let attempts = stmt.query_map([run_id, task], |r| r.get(0))?;
        Ok(attempts.collect::<Result<_, _>>()?)
    }

    /// The answers of one round that are in the journal of `run_id` itself. A
    /// call that failed and was made again has its answer.
    fn own_answers(
        &self,
        run_id: &str,
        task: &str,
        round: usize,
    ) -> Result<HashMap<Call, Result<Value, String>>, Error> {
        let rejected = self.rejected_attempts(run_id, task)?;
        let after = match round.checked_sub(1) {
            None => Some(0),
            Some(before) => rejected.get(before).copied(),
        };
        let Some(after) = after else {
            return Ok(HashMap::new());
        };
        let until = rejected.get(round).copied().unwrap_or(u32::MAX);
        // Failures first, so that an answer to the same call replaces them.
        let mut stmt = self.conn.prepare(
            "SELECT name, nth, request, answer, error FROM steps
             WHERE run_id = ?1 AND task = ?2 AND attempt > ?3 AND attempt <= ?4
             ORDER BY answer IS NOT NULL, seq",
        )?;
        let mut rows = stmt.query(params![run_id, task, after, until])?;
        let mut opener = TextOpener::new(self, run_id);
        let mut answers = HashMap::new();
        while let Some(r) = rows.next()? {
            let request: Vec<u8> = r.get(2)?;
            let answer: Option<Vec<u8>> = r.get(3)?;
            let error: Option<Vec<u8>> = r.get(4)?;
            let call = Call {
                step: r.get(0)?,
                nth: r.get(1)?,
                request: opener
                    .open(Some(&request), REQUEST_CONTEXT)?
                    .unwrap_or_default(),
            };
            let result = match opener.open(answer.as_deref(), ANSWER_CONTEXT)? {
                Some(answer) => Ok(serde_json::from_str(&answer)?),
                None => Err(opener
                    .open(error.as_deref(), STEP_ERROR_CONTEXT)?
                    .unwrap_or_default()),
            };
            answers.insert(call, result);
        }
        Ok(answers)
    }

    /// Every step of a task, in the order they finished. Without the run's key
    /// the request, the answer and the error are `None`, as
    /// [`Store::content`] tells.
    pub fn steps(&self, run_id: &str, task: &str) -> Result<Vec<StepEntry>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, attempt, name, request, answer, error, started_at, took_ms,
                    input_tokens, output_tokens, cost
             FROM steps WHERE run_id = ?1 AND task = ?2 ORDER BY seq",
        )?;
        let mut rows = stmt.query([run_id, task])?;
        let mut opener = TextOpener::or_metadata_only(self, run_id);
        let mut steps = Vec::new();
        while let Some(r) = rows.next()? {
            let request: Vec<u8> = r.get(3)?;
            let answer: Option<Vec<u8>> = r.get(4)?;
            let error: Option<Vec<u8>> = r.get(5)?;
            let request = opener.open(Some(&request), REQUEST_CONTEXT)?;
            let failed = answer.is_none();
            let answer = opener.open(answer.as_deref(), ANSWER_CONTEXT)?;
            steps.push(StepEntry {
                seq: r.get(0)?,
                attempt: r.get(1)?,
                step: r.get(2)?,
                request: request
                    .map(|text| serde_json::from_str(&text))
                    .transpose()?
                    .filter(|request: &Value| !request.is_null()),
                answer: answer.map(|text| serde_json::from_str(&text)).transpose()?,
                failed,
                error: opener.open(error.as_deref(), STEP_ERROR_CONTEXT)?,
                started_at: r.get(6)?,
                took_ms: r.get(7)?,
                usage: usage_at(&r, 8)?,
            });
        }
        Ok(steps)
    }

    /// What the steps of each task of a run and of its verifiers used, over
    /// all its attempts. Tasks
    /// whose steps recorded nothing are left out.
    pub fn step_usage(&self, run_id: &str) -> Result<BTreeMap<String, Usage>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT task, CAST(SUM(input_tokens) AS BIGINT), CAST(SUM(output_tokens) AS BIGINT),
                    SUM(cost) FROM steps
             WHERE run_id = ?1 AND input_tokens IS NOT NULL GROUP BY task",
        )?;
        let rows = stmt.query_map([run_id], |r| Ok((r.get(0)?, usage_at(r, 1)?)))?;
        let mut by_task = BTreeMap::new();
        for row in rows {
            let (task, usage) = row?;
            by_task.extend(usage.map(|usage| (task, usage)));
        }
        Ok(by_task)
    }

    /// Keeps the budgets the flow of a run declares, in place of those it had.
    pub(crate) fn set_budgets(
        &self,
        run_id: &str,
        budgets: &[Declared],
        owner: &str,
    ) -> Result<(), Error> {
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, run_id, owner)?;
        tx.write("DELETE FROM budgets WHERE run_id = ?1", [run_id])?;
        for Declared {
            name,
            is_flow,
            limits,
        } in budgets
        {
            tx.write(
                "INSERT INTO budgets (run_id, task, is_flow, tokens, cost, time_ms, steps)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    run_id,
                    name,
                    is_flow,
                    limits.tokens,
                    limits.cost,
                    limits.time.map(millis),
                    limits.steps,
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Replaces what each task of a run comes after, given in pairs.
    pub(crate) fn set_dependencies<'t>(
        &self,
        run_id: &str,
        pairs: impl Iterator<Item = (&'t str, &'t str)>,
        owner: &str,
    ) -> Result<(), Error> {
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, run_id, owner)?;
        tx.write("DELETE FROM dependencies WHERE run_id = ?1", [run_id])?;
        for (task, after) in pairs {
            tx.write(
                "INSERT INTO dependencies (run_id, task, after) VALUES (?1, ?2, ?3)",
                [run_id, task, after],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The tasks that each task of a run comes after, without the tasks that come
    /// after none. A task inside a flow is `report/clean`, and the instances of
    /// mapped and spawned tasks are left out.
    pub fn dependencies(&self, run_id: &str) -> Result<BTreeMap<String, Vec<String>>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT task, after FROM dependencies WHERE run_id = ?1 ORDER BY task, after",
        )?;
        let pairs = stmt.query_map([run_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let mut dependencies: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for pair in pairs {
            let (task, after) = pair?;
            dependencies.entry(task).or_default().push(after);
        }
        Ok(dependencies)
    }

    /// The budgets of a run and what was used of each. A mapped or spawned
    /// task has one per instance that ran.
    pub fn budgets(&self, run_id: &str) -> Result<Vec<BudgetEntry>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT task, is_flow, tokens, cost, time_ms, steps FROM budgets
             WHERE run_id = ?1 ORDER BY seq",
        )?;
        let rows = stmt.query_map([run_id], |r| {
            let time: Option<u64> = r.get(4)?;
            Ok(Declared {
                name: r.get(0)?,
                is_flow: r.get(1)?,
                limits: Budget {
                    tokens: r.get(2)?,
                    cost: r.get(3)?,
                    time: time.map(Duration::from_millis),
                    steps: r.get(5)?,
                },
            })
        })?;
        let declared: Vec<Declared> = rows.collect::<Result<_, _>>()?;
        if declared.is_empty() {
            return Ok(Vec::new());
        }
        let uses = self.uses(run_id, &self.history(run_id)?)?;
        let tasks: BTreeSet<&str> = uses.iter().map(|used| used.task.as_str()).collect();
        let mut budgets = Vec::new();
        for budget in declared {
            let instances = tasks.iter().filter(|task| match &budget.name {
                Some(name) if !budget.is_flow => is_instance(task, name),
                _ => false,
            });
            let mut each: Vec<Declared> = instances
                .map(|instance| Declared {
                    name: Some((*instance).to_owned()),
                    ..budget
                })
                .collect();
            if each.is_empty() {
                each.push(budget);
            }
            budgets.extend(each.into_iter().map(|budget| BudgetEntry {
                used: budget.used(&uses),
                limits: budget.limits,
                task: budget.name,
            }));
        }
        Ok(budgets)
    }

    /// What each attempt of a run used, given its history.
    pub(crate) fn uses(
        &self,
        run_id: &str,
        history: &[HistoryEntry],
    ) -> Result<Vec<AttemptUse>, Error> {
        let mut calls = CallsOf::new();
        // The time of a step says when an interrupted attempt was still alive.
        let mut stmt = self.conn.prepare(
            "SELECT task, attempt, started_at + took_ms, input_tokens, output_tokens, cost
             FROM steps WHERE run_id = ?1",
        )?;
        let mut rows = stmt.query([run_id])?;
        while let Some(r) = rows.next()? {
            let (spent, last): &mut (Spent, i64) = calls.entry((r.get(0)?, r.get(1)?)).or_default();
            spent.steps += 1;
            *last = (*last).max(r.get(2)?);
            if let Some(usage) = usage_at(&r, 3)? {
                spent.add(usage);
            }
        }
        Ok(budget::uses(history, calls))
    }

    /// Starts a transaction that everything until [`Store::commit`] or
    /// [`Store::roll_back`] belongs to. Others wait meanwhile to write.
    pub(crate) fn begin(&self) -> Result<(), Error> {
        Ok(self.conn.begin()?)
    }

    pub(crate) fn commit(&self) -> Result<(), Error> {
        Ok(self.conn.commit()?)
    }

    pub(crate) fn roll_back(&self) {
        // It may be undone already, after an error such as a full disk.
        let _ = self.conn.roll_back();
    }

    /// Adds a transition while `owner` still holds the run, and fails with
    /// [`Error::LeaseLost`] otherwise. Checking in the same write transaction
    /// keeps a process that stalled past its lease from writing over the one
    /// that took the run, which could otherwise reopen a finished task.
    pub(crate) fn record(&self, t: &Transition<'_>, owner: &str) -> Result<(), Error> {
        self.record_all(t.run_id, std::slice::from_ref(t), owner)
    }

    /// Like [`Store::record`], for several transitions of `run_id` that a
    /// crash must not separate.
    pub(crate) fn record_all(
        &self,
        run_id: &str,
        transitions: &[Transition<'_>],
        owner: &str,
    ) -> Result<(), Error> {
        let key = self.run_key(run_id)?;
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, run_id, owner)?;
        for t in transitions {
            append(&tx, &key, t, &[])?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Stores the verdicts of one attempt together with the transition they
    /// lead to, so a crash never keeps one without the other.
    pub(crate) fn record_verdicts(
        &self,
        verdicts: &[NewVerdict],
        t: &Transition<'_>,
        owner: &str,
    ) -> Result<(), Error> {
        let key = self.run_key(t.run_id)?;
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, t.run_id, owner)?;
        append(&tx, &key, t, verdicts)?;
        tx.commit()?;
        Ok(())
    }

    /// Every verdict of a run, oldest first. Without the run's key the
    /// feedback is `None`, as [`Store::content`] tells.
    pub fn verdicts(&self, run_id: &str) -> Result<Vec<VerdictEntry>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, task, attempt, verifier, passed, feedback, took_ms, at
             FROM verdicts WHERE run_id = ?1 ORDER BY seq",
        )?;
        let mut rows = stmt.query([run_id])?;
        let mut opener = TextOpener::or_metadata_only(self, run_id);
        let mut verdicts = Vec::new();
        while let Some(r) = rows.next()? {
            let sealed: Option<Vec<u8>> = r.get(5)?;
            let feedback = opener.open(sealed.as_deref(), FEEDBACK_CONTEXT)?;
            verdicts.push(VerdictEntry {
                seq: r.get(0)?,
                task: r.get(1)?,
                attempt: r.get(2)?,
                verifier: r.get(3)?,
                passed: r.get(4)?,
                feedback,
                took_ms: r.get(6)?,
                at: r.get(7)?,
            });
        }
        Ok(verdicts)
    }

    /// Walks the hash chain of a run again and returns where it breaks, or
    /// `None` when its record, transitions, verdicts, steps and outputs are as
    /// they were written. What this proves is in `docs/security.md`.
    pub fn verify(&self, run_id: &str) -> Result<Option<Break>, Error> {
        // One read transaction, so a run still being written is checked as
        // of a single moment.
        let tx = self.conn.read_transaction()?;
        let info = self.run_info(run_id)?;
        let (params, created_at, head): (Vec<u8>, i64, String) = tx.query_row(
            "SELECT params, created_at, head FROM runs WHERE id = ?1",
            [run_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let mut prev = chain::start(&chain::RunRecord {
            id: run_id,
            project: &info.project,
            flow: &info.flow,
            params: &params,
            created_at,
            replay: info.replay.as_ref(),
        });
        // The chain covers what is stored, sealed, so it needs no key. Only
        // the outputs are opened, and without the run's key they are not
        // checked, as `Store::content` tells.
        let key = match self.run_key(run_id) {
            Ok(key) => Some(key),
            Err(Error::Key(_) | Error::RunKeyGone(_)) => None,
            Err(err) => return Err(err),
        };

        // The verdicts of each transition, in the order they were written.
        let mut verdicts: BTreeMap<i64, Vec<(i64, Value)>> = BTreeMap::new();
        {
            let mut stmt = tx.prepare(
                "SELECT seq, transition, task, attempt, verifier, passed, feedback, took_ms, at
                 FROM verdicts WHERE run_id = ?1 ORDER BY seq",
            )?;
            let mut rows = stmt.query([run_id])?;
            while let Some(r) = rows.next()? {
                let task: String = r.get(2)?;
                let verifier: String = r.get(4)?;
                let feedback = stored_bytes(&r, 6)?;
                let content = chain::VerdictRecord {
                    task: &task,
                    attempt: r.get(3)?,
                    verifier: &verifier,
                    passed: r.get(5)?,
                    feedback: feedback.as_deref(),
                    took_ms: r.get(7)?,
                    at: r.get(8)?,
                }
                .content();
                verdicts
                    .entry(r.get(1)?)
                    .or_default()
                    .push((r.get(0)?, content));
            }
        }

        let (mut steps, uncovered) = steps_by_transition(&tx, run_id)?;

        let mut stmt = tx.prepare(
            "SELECT seq, task, attempt, state, reason, actor, output, labels, at, hash, request
             FROM transitions WHERE run_id = ?1 ORDER BY seq",
        )?;
        let requests = requests(&tx, run_id, "")?;
        let mut rows = stmt.query([run_id])?;
        while let Some(r) = rows.next()? {
            let seq: i64 = r.get(0)?;
            let request: Option<i64> = r.get(10)?;
            let request = request
                .and_then(|id| requests.get(&id))
                .map(StoredRequest::content);
            let task: Option<String> = r.get(1)?;
            let state: String = r.get(3)?;
            let reason = stored_bytes(&r, 4)?;
            let actor: String = r.get(5)?;
            let output: Option<String> = r.get(6)?;
            let labels: Option<String> = r.get(7)?;
            let stored: String = r.get(9)?;
            let own: Vec<Value> = verdicts
                .remove(&seq)
                .unwrap_or_default()
                .into_iter()
                .map(|(_, content)| content)
                .collect();
            let link = chain::Link {
                run_id,
                task: task.as_deref(),
                attempt: r.get(2)?,
                state: &state,
                reason: reason.as_deref(),
                actor: &actor,
                request: request.as_ref(),
                output: output.as_deref(),
                labels: labels.as_deref(),
                at: r.get(8)?,
            };
            let covered: Vec<Value> = steps
                .remove(&seq)
                .unwrap_or_default()
                .into_iter()
                .map(|(_, content)| content)
                .collect();
            if chain::link(&prev, &link, &own, &covered) != stored {
                return Ok(Some(Break::Transition(seq)));
            }
            if let (Some(output), Some(key)) = (&output, &key)
                && !self.output_matches(&tx, key, run_id, output, info.pulled.is_some())?
            {
                return Ok(Some(Break::Output(seq)));
            }
            prev = stored;
        }
        let stray = verdicts.values().flatten().map(|(seq, _)| *seq).min();
        if let Some(seq) = stray {
            return Ok(Some(Break::Verdict(seq)));
        }
        // A run that goes on covers its last steps with its next transition.
        let finished = run_state(&tx, run_id)?.is_some_and(RunState::is_terminal);
        let mut stray: Vec<i64> = steps.values().flatten().map(|(seq, _)| *seq).collect();
        if finished {
            stray.extend(uncovered);
        }
        if let Some(seq) = stray.into_iter().min() {
            return Ok(Some(Break::Step(seq)));
        }
        if prev != head {
            return Ok(Some(Break::Head));
        }
        Ok(None)
    }

    /// The first thing a person did in a run that they did not sign, or the end of the
    /// run when that is what is wrong, or `None`. It trusts the history, so it only
    /// says something of one for which [`Store::verify`] finds no break. Who started a
    /// run by hand is not signed.
    pub fn check_signatures(
        &self,
        run_id: &str,
        known: &Signers,
    ) -> Result<Option<Unproven>, Error> {
        let tx = self.conn.read_transaction()?;
        let requests = requests(&tx, run_id, "")?;
        let mut stmt = tx.prepare(
            "SELECT seq, task, state, actor, output, request,
                    EXISTS (SELECT 1 FROM verdicts v
                            WHERE v.run_id = t.run_id AND v.transition = t.seq
                              AND v.verifier LIKE 'user:%')
             FROM transitions t WHERE run_id = ?1 ORDER BY seq",
        )?;
        let mut rows = stmt.query([run_id])?;
        // The first one is the start of the run.
        rows.next()?;
        while let Some(r) = rows.next()? {
            let (task, output): (Option<String>, Option<String>) = (r.get(1)?, r.get(4)?);
            let (state, actor): (String, String) = (r.get(2)?, r.get(3)?);
            let (request, decided): (Option<i64>, bool) = (r.get(5)?, r.get(6)?);
            let person = actor.strip_prefix("user:");
            if person.is_none() && !decided && request.is_none() {
                continue;
            }
            let why = match request.and_then(|id| requests.get(&id)) {
                None => Some(Doubt::Unsigned),
                Some(request)
                    if person.is_some_and(|person| person != request.request.actor)
                        || !request.allows(task.as_deref(), &state, output.as_deref())
                        || !self.has_its_reason(request)? =>
                {
                    Some(Doubt::Forged)
                }
                Some(request) => doubt(
                    sign::REQUEST,
                    &request.request.to_sign(),
                    &request.signer,
                    &request.signature,
                    |key| known.accept(key, &request.request.actor),
                ),
            };
            if let Some(why) = why {
                let transition = Some(r.get(0)?);
                return Ok(Some(Unproven { transition, why }));
            }
        }
        if !run_state(&tx, run_id)?.is_some_and(RunState::is_terminal) {
            return Ok(None);
        }
        let (head, signer, signature): (String, Option<String>, Option<String>) = tx.query_row(
            "SELECT head, signer, signature FROM runs WHERE id = ?1",
            [run_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let why = match (signer, signature) {
            (Some(signer), Some(signature)) => doubt(
                sign::END,
                &end_to_sign(run_id, &head),
                &signer,
                &signature,
                |key| known.know(key),
            ),
            _ => Some(Doubt::Unsigned),
        };
        Ok(why.map(|why| Unproven {
            transition: None,
            why,
        }))
    }

    /// Whether the reason stored with a request is the one that was signed, which only
    /// the key of the run can tell.
    fn has_its_reason(&self, stored: &StoredRequest) -> Result<bool, Error> {
        let request = &stored.request;
        if stored.reason.is_none() || self.content(&request.run)? != Content::Readable {
            return Ok(true);
        }
        let mut opener = TextOpener::new(self, &request.run);
        let reason = match opener.open(stored.reason.as_deref(), CONTROL_CONTEXT) {
            Ok(reason) => reason.unwrap_or_default(),
            Err(Error::Decrypt) => return Ok(false),
            Err(err) => return Err(err),
        };
        let key = self.reason_key(&request.run, request.requested_at)?;
        Ok(request.reason_id == Some(key.id_of(&reason)))
    }

    /// Whether output `hash` of `run_id` is there, opens with the run's key
    /// and still has that id. The id of one that was `pulled` comes from a key that
    /// stayed in the other store, but it was sealed for that id and for no other.
    fn output_matches(
        &self,
        conn: &Connection,
        key: &Key,
        run_id: &str,
        hash: &str,
        pulled: bool,
    ) -> Result<bool, Error> {
        let sealed: Option<Vec<u8>> = conn
            .query_row(
                "SELECT data FROM blobs WHERE run_id = ?1 AND hash = ?2",
                [run_id, hash],
                |r| r.get(0),
            )
            .optional()?;
        let Some(sealed) = sealed else {
            return Ok(false);
        };
        let data = match key.open(&sealed, &output_context(hash)) {
            Ok(data) => data,
            Err(Error::Decrypt) => return Ok(false),
            Err(err) => return Err(err),
        };
        if pulled {
            return Ok(true);
        }
        let id = blake3::keyed_hash(self.id_key()?.as_bytes(), &data);
        Ok(id.to_hex().as_str() == hash)
    }

    /// Stores `value` as an output of `run_id`, sealed with the run's key,
    /// and returns its id and its size in bytes. The id is the BLAKE3 of the
    /// JSON keyed with the store's blob-id key, so the same value gets the
    /// same id in every run of this store and an unrelated id anywhere else.
    pub(crate) fn put_blob(&self, run_id: &str, value: &Value) -> Result<(String, usize), Error> {
        let data = Zeroizing::new(serde_json::to_vec(value)?);
        let hash = blake3::keyed_hash(self.id_key()?.as_bytes(), &data)
            .to_hex()
            .to_string();
        let sealed = self.run_key(run_id)?.seal(&data, &output_context(&hash))?;
        self.conn.write(
            "INSERT INTO blobs (run_id, hash, data) VALUES (?1, ?2, ?3)
             ON CONFLICT DO NOTHING",
            params![run_id, hash, sealed],
        )?;
        Ok((hash, data.len()))
    }

    /// The last run of the same flow and params that succeeded before
    /// `run_id`, or before the run it replays, when `task` had the same output there as it has in `run_id`.
    /// Limit: params are encrypted, so it opens those of each earlier run
    /// until some match, which is slow after thousands of runs with others.
    pub(crate) fn same_output_before(
        &self,
        run_id: &str,
        task: &str,
    ) -> Result<Option<String>, Error> {
        let params = self.params(run_id)?;
        let original = self.original_of(run_id)?;
        let mut stmt = self.conn.prepare(
            "SELECT r.id FROM runs r JOIN runs this ON this.id = ?1
             WHERE r.project = this.project AND r.flow = this.flow AND r.id < this.id
               AND r.replay_of IS NULL AND r.pulled_at IS NULL AND (SELECT state FROM transitions
                    WHERE run_id = r.id AND task IS NULL ORDER BY seq DESC LIMIT 1) = ?2
             ORDER BY r.id DESC",
        )?;
        let earlier = stmt.query_map([original.as_str(), RunState::Succeeded.as_str()], |r| {
            r.get::<String>(0)
        })?;
        for id in earlier {
            let id = id?;
            match self.params(&id) {
                Ok(other) if other == params => {
                    let same = self.last_output(&id, task)? == self.last_output(run_id, task)?;
                    return Ok(same.then_some(id));
                }
                Ok(_) | Err(Error::RunKeyGone(_) | Error::Decrypt) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(None)
    }

    /// The run that `run_id` replays, or itself.
    fn original_of(&self, run_id: &str) -> Result<String, Error> {
        let mut original = run_id.to_owned();
        while let Some(replay) = self.run_info(&original)?.replay {
            original = replay.run;
        }
        Ok(original)
    }

    /// The runs whose output of `task` counts as an earlier one for `run_id`, up to
    /// `last` of them and the newest first. See [`crate::VerifyCtx::earlier`].
    pub(crate) fn accepted_before(
        &self,
        run_id: &str,
        task: &str,
        last: usize,
        across: &[String],
    ) -> Result<Vec<String>, Error> {
        let without = |mut params: Value| {
            if let Value::Object(params) = &mut params {
                params.retain(|name, _| !across.contains(name));
            }
            params
        };
        let params = without(self.params(run_id)?);
        let original = self.original_of(run_id)?;
        // A replay may reach a task that its run never did, and then it counts from
        // the beginning of that run.
        let began: i64 = self.conn.query_row(
            "SELECT COALESCE(
                (SELECT MIN(at) FROM transitions
                 WHERE run_id = ?1 AND task = ?2 AND state = ?3),
                (SELECT created_at FROM runs WHERE id = ?1))",
            [original.as_str(), task, TaskState::Running.as_str()],
            |r| r.get(0),
        )?;
        let mut stmt = self.conn.prepare(
            "SELECT r.id FROM runs r JOIN runs this ON this.id = ?1
             WHERE r.project = this.project AND r.flow = this.flow AND r.id <> this.id
               AND r.replay_of IS NULL AND r.pulled_at IS NULL AND r.created_at <= ?3
               AND (SELECT CASE WHEN at <= ?3 THEN state END FROM transitions
                    WHERE run_id = r.id AND task IS NULL ORDER BY seq DESC LIMIT 1) = ?2
             ORDER BY r.id DESC",
        )?;
        let earlier = stmt.query_map(
            params![original, RunState::Succeeded.as_str(), began],
            |r| r.get::<String>(0),
        )?;
        let mut accepted = Vec::new();
        for id in earlier {
            if accepted.len() == last {
                break;
            }
            let id = id?;
            match self.params(&id) {
                Ok(other) if without(other.clone()) == params => {
                    if self.last_output(&id, task)?.is_some() {
                        accepted.push(id);
                    }
                }
                Ok(_) | Err(Error::RunKeyGone(_) | Error::Decrypt) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(accepted)
    }

    /// The id of the output of `task`, `None` unless it succeeded.
    /// What a task of a run returned, or `None` when it did not succeed.
    pub fn output(&self, run_id: &str, task: &str) -> Result<Option<Value>, Error> {
        match self.last_output(run_id, task)? {
            Some(hash) => Ok(Some(self.get_blob(run_id, &hash)?)),
            None => Ok(None),
        }
    }

    /// The labels of the data that a task of a run handled last.
    pub(crate) fn last_labels(&self, run_id: &str, task: &str) -> Result<Vec<String>, Error> {
        let labels = self.conn.query_row(
            "SELECT COALESCE(labels, '[]') FROM transitions
             WHERE run_id = ?1 AND task = ?2 ORDER BY seq DESC LIMIT 1",
            [run_id, task],
            |r| json_list(r, 0),
        );
        Ok(labels.optional()?.unwrap_or_default())
    }

    fn last_output(&self, run_id: &str, task: &str) -> Result<Option<String>, Error> {
        let last: Option<(String, Option<String>)> = self
            .conn
            .query_row(
                "SELECT state, output FROM transitions
                 WHERE run_id = ?1 AND task = ?2 ORDER BY seq DESC LIMIT 1",
                [run_id, task],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((state, output)) = last else {
            return Ok(None);
        };
        let succeeded = parse::<TaskState>(&state)?.succeeded();
        Ok(output.filter(|_| succeeded))
    }

    /// Stores many values at once, in one transaction, and gives their ids.
    pub(crate) fn put_blobs<'v>(
        &self,
        run_id: &str,
        values: impl Iterator<Item = &'v Value>,
    ) -> Result<Vec<String>, Error> {
        let tx = self.conn.transaction()?;
        let hashes = values
            .map(|value| Ok(self.put_blob(run_id, value)?.0))
            .collect::<Result<_, Error>>()?;
        tx.commit()?;
        Ok(hashes)
    }

    /// An output of `run_id`, opened with the run's key.
    pub fn get_blob(&self, run_id: &str, hash: &str) -> Result<Value, Error> {
        let sealed: Vec<u8> = self.conn.query_row(
            "SELECT data FROM blobs WHERE run_id = ?1 AND hash = ?2",
            [run_id, hash],
            |r| r.get(0),
        )?;
        let data = self.run_key(run_id)?.open(&sealed, &output_context(hash))?;
        Ok(serde_json::from_slice(&data)?)
    }

    /// The run holding the newest copy of a cached output, and its id.
    pub(crate) fn cache_get(&self, key: &str) -> Result<Option<(String, String)>, Error> {
        Ok(self
            .conn
            .query_row(
                "SELECT run_id, output FROM cache WHERE key = ?1",
                [key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?)
    }

    pub(crate) fn cache_put(&self, key: &str, run_id: &str, output: &str) -> Result<(), Error> {
        self.conn.write(
            "INSERT INTO cache (key, run_id, output, at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (key) DO UPDATE SET run_id = ?2, output = ?3, at = ?4",
            params![key, run_id, output, now_ms()],
        )?;
        Ok(())
    }

    /// Current state of every task that has at least one transition.
    pub fn task_states(&self, run_id: &str) -> Result<Vec<TaskSnapshot>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT t.task, t.state, t.attempt, t.output FROM transitions t
             JOIN (SELECT MAX(seq) AS seq FROM transitions
                   WHERE run_id = ?1 AND task IS NOT NULL GROUP BY task) last
               ON t.seq = last.seq
             ORDER BY t.seq",
        )?;
        let rows = stmt.query_map([run_id], |r| {
            Ok((
                r.get::<String>(0)?,
                r.get::<String>(1)?,
                r.get(2)?,
                r.get(3)?,
            ))
        })?;
        rows.map(|row| {
            let (task, state, attempt, output) = row?;
            Ok(TaskSnapshot {
                task,
                state: parse(&state)?,
                attempt,
                output,
            })
        })
        .collect()
    }

    /// Current state of the run, `None` before its first transition.
    pub fn run_state(&self, run_id: &str) -> Result<Option<RunState>, Error> {
        run_state(&self.conn, run_id)
    }

    /// Queues a control request, signed by [`Store::signed_by`] or this user. A retry of
    /// a finished run also reopens it, so a daemon or [`crate::Engine::resume`] applies
    /// it. `reason` is only read for a rejection.
    pub fn request(
        &mut self,
        run_id: &str,
        action: Control,
        task: Option<&str>,
        actor: &str,
        reason: Option<&str>,
    ) -> Result<(), Error> {
        let request = self.draft(run_id, action, task, actor, reason)?;
        let signed = request.sign(self.signer()?);
        self.send(&signed, reason)
    }

    /// A request for someone to sign, maybe on another machine. Nothing is stored yet.
    pub fn draft(
        &self,
        run_id: &str,
        action: Control,
        task: Option<&str>,
        actor: &str,
        reason: Option<&str>,
    ) -> Result<Request, Error> {
        self.is_from_here(run_id)?;
        let requested_at = now_ms();
        let reason_id = match reason {
            Some(reason) => Some(self.reason_key(run_id, requested_at)?.id_of(reason)),
            None => None,
        };
        let output = match (action, task) {
            (Control::Approve | Control::Reject, Some(task)) => {
                waiting_output(&self.conn, run_id, task)?
            }
            _ => None,
        };
        Ok(Request {
            run: run_id.into(),
            action: action.as_str().into(),
            task: task.map(Into::into),
            output,
            actor: actor.into(),
            reason_id,
            requested_at,
        })
    }

    /// Nobody asks for anything in a run that ran on another machine.
    fn is_from_here(&self, run_id: &str) -> Result<(), Error> {
        if self.run_info(run_id)?.pulled.is_some() {
            return Err(Error::Remote(format!(
                "run {run_id} ran on another machine and never goes on here, but it can be replayed"
            )));
        }
        Ok(())
    }

    /// What names the reason of a request of that moment, see [`Request::reason_id`].
    pub fn reason_key(&self, run_id: &str, requested_at: i64) -> Result<ReasonKey, Error> {
        let key = self.run_key(run_id)?;
        Ok(ReasonKey::new(key.as_bytes(), requested_at))
    }

    /// Queues a request that someone signed, with the `reason` it has.
    pub fn send(&mut self, signed: &SignedRequest, reason: Option<&str>) -> Result<(), Error> {
        let request = &signed.request;
        let run_id = request.run.as_str();
        let action: Control = parse(&request.action)?;
        self.is_from_here(run_id)?;
        let reason_id = match reason {
            Some(reason) => {
                let key = self.reason_key(run_id, request.requested_at)?;
                Some(key.id_of(reason))
            }
            None => None,
        };
        let message = request.to_sign();
        if reason_id != request.reason_id
            || !signed
                .signer
                .signed(sign::REQUEST, &message, &signed.signature)
        {
            return Err(Error::Remote("the signature is not of this request".into()));
        }
        // Only a reason and a retry, which reopens the run, need the run's
        // key, so a pause or a cancel also works where the key is not.
        let reason = match reason {
            Some(text) => Some(
                self.run_key(run_id)?
                    .seal(text.as_bytes(), CONTROL_CONTEXT)?,
            ),
            None => None,
        };
        let retry_key = match action {
            Control::Retry => Some(self.run_key(run_id)?),
            _ => None,
        };
        // It has the turn to write, so two retries of the same finished run
        // cannot both see it finished and reopen it twice.
        let tx = self.conn.transaction()?;
        let id: i64 = tx.query_row(
            "INSERT INTO controls (run_id, action, task, output, actor, reason, reason_id,
                                   requested_at, signer, signature)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) RETURNING id",
            params![
                run_id,
                request.action,
                request.task,
                request.output,
                request.actor,
                reason,
                request.reason_id,
                request.requested_at,
                signed.signer.to_string(),
                signed.signature.to_string(),
            ],
            |r| r.get(0),
        )?;
        if let Some(key) = &retry_key
            && run_state(&tx, run_id)?.is_some_and(RunState::is_terminal)
        {
            tx.write("INSERT INTO active_runs (run_id) VALUES (?1)", [run_id])?;
            let name = format!("user:{}", request.actor);
            append(
                &tx,
                key,
                &Transition {
                    run_id,
                    task: None,
                    attempt: 0,
                    state: RunState::Running.as_str(),
                    reason: Some("reopened to retry a task"),
                    actor: Actor {
                        name: &name,
                        request: Some(id),
                    },
                    output: None,
                    labels: &[],
                },
                &[],
            )?;
        }
        tx.commit()?;
        if let Some(path) = &self.path {
            crate::wake::ring(path, run_id);
        }
        Ok(())
    }

    /// The file of the store or the address of its server, `None` for one in memory.
    pub(crate) fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Takes the pending requests of a run in order and marks them applied.
    /// Limit: a crash before their effect is recorded drops them, a window of one
    /// scheduling step.
    /// The control requests not applied yet, marked as applied. Only `owner`
    /// takes them, so a process that lost the run leaves them to the new one.
    pub(crate) fn take_controls(
        &mut self,
        run_id: &str,
        owner: &str,
    ) -> Result<Vec<ControlRequest>, Error> {
        // It has the turn to write, so no request can slip in between the read
        // and the update.
        let tx = self.conn.transaction()?;
        ensure_owner(&tx, run_id, owner)?;
        let requests = requests(&tx, run_id, "AND applied_at IS NULL")?;
        if !requests.is_empty() {
            tx.write(
                "UPDATE controls SET applied_at = ?2 WHERE run_id = ?1 AND applied_at IS NULL",
                params![run_id, now_ms()],
            )?;
        }
        tx.commit()?;
        let mut opener = TextOpener::new(self, run_id);
        requests
            .into_iter()
            .map(|(id, stored)| {
                Ok(ControlRequest {
                    id,
                    action: parse(&stored.request.action)?,
                    task: stored.request.task,
                    output: stored.request.output,
                    actor: stored.request.actor,
                    reason: opener.open(stored.reason.as_deref(), CONTROL_CONTEXT)?,
                })
            })
            .collect()
    }
}

/// One occurrence of a trigger, as the daemon fires it.
#[derive(Clone, Copy)]
pub(crate) struct Occurrence<'a> {
    pub project: &'a str,
    pub flow: &'a str,
    pub name: &'a str,
    /// The schedule with its params, the reason of the run.
    pub cause: &'a str,
    pub arrived: Arrived<'a>,
    /// When the trigger fires after this.
    pub next: Next,
    pub params: &'a Value,
    pub overlap: Overlap,
    pub ends: &'a Ends,
    /// Whether the runs that ended before now do not count for the next time.
    pub forgets_runs: bool,
}

/// What makes a trigger fire, with its time in Unix milliseconds.
#[derive(Clone, Copy)]
pub(crate) enum Arrived<'a> {
    /// The time it was due at.
    Due(i64),
    Event {
        seq: i64,
        at: i64,
    },
    /// The marks of the files that a run gets, and of all that there are.
    Files {
        settled: &'a [String],
        present: &'a [String],
        at: i64,
    },
}

/// A schedule as the daemon declares it to the store.
pub(crate) struct Trigger<'a> {
    pub name: String,
    pub title: &'a str,
    /// When it comes due for the first time.
    pub next: Next,
    /// Whether it waits for runs to end after that.
    pub waits: bool,
    pub ends: &'a Ends,
    /// The marks of the files it watches, which do not count when it is new.
    pub files: Vec<String>,
}

/// How many transitions a trigger that waits for runs looks at again at most.
const LOOK_BACK: i64 = 1_000;

/// For each row that goes, the database looks for others that point at it. Without
/// these it reads a whole table every time. They only last while runs are pruned, since
/// to make them takes a moment and to keep them would slow every task down.
const PRUNE_INDEXES: &str = "
    CREATE INDEX prune_cache ON cache(run_id, output);
    CREATE INDEX prune_controls ON controls(run_id);
    CREATE INDEX prune_steps ON steps(transition);
    CREATE INDEX prune_transitions ON transitions(request) WHERE request IS NOT NULL;
    CREATE INDEX prune_verdicts ON verdicts(transition);";

/// How `ended_why` begins for a schedule that one of its runs ended.
const ENDED_BY_TASK: &str = "ended by ";

struct TriggerState {
    due: Option<i64>,
    started: u32,
    succeeded: u32,
    ended: bool,
    ended_by_task: bool,
    seen: i64,
    after_runs: Vec<String>,
}

/// A column with a JSON array of texts.
fn json_list(row: &Row, i: usize) -> sql::Result<Vec<String>> {
    let text: String = row.get(i)?;
    serde_json::from_str(&text).map_err(|err| row.unlike(i, err))
}

fn trigger_state(
    conn: &Connection,
    project: &str,
    flow: &str,
    name: &str,
) -> Result<Option<TriggerState>, Error> {
    let state = conn.query_row(
        "SELECT due_at, started, succeeded, ended_at IS NOT NULL,
                ended_why IS NOT NULL AND ended_why LIKE ?4 || '%', seen, after_runs
         FROM triggers WHERE project = ?1 AND flow = ?2 AND name = ?3",
        [project, flow, name, ENDED_BY_TASK],
        |r| {
            Ok(TriggerState {
                due: r.get(0)?,
                started: r.get(1)?,
                succeeded: r.get(2)?,
                ended: r.get(3)?,
                ended_by_task: r.get(4)?,
                seen: r.get(5)?,
                after_runs: json_list(r, 6)?,
            })
        },
    );
    Ok(state.optional()?)
}

/// Makes the trigger `[project, flow, name]` fire at `next`, or ends it when that
/// is what `ends` says of the runs it has started. One that a task ended is left.
fn settle_trigger(
    conn: &Connection,
    [project, flow, name]: [&str; 3],
    next: Next,
    ends: &Ends,
) -> Result<(), Error> {
    let Some(trigger) = trigger_state(conn, project, flow, name)? else {
        return Ok(());
    };
    if trigger.ended_by_task {
        return Ok(());
    }
    let why = ends.why(trigger.started, trigger.succeeded, next);
    let due = match next {
        Next::At(due) if why.is_none() => Some(due),
        _ => None,
    };
    conn.write(
        "UPDATE triggers SET due_at = ?4, ended_why = ?5,
                ended_at = CASE WHEN CAST(?5 AS TEXT) IS NOT NULL
                                THEN COALESCE(ended_at, ?6) END
         WHERE project = ?1 AND flow = ?2 AND name = ?3",
        params![project, flow, name, due, why, now_ms()],
    )?;
    Ok(())
}

/// Counts a run that succeeds for the schedule that started it, which may end it.
/// Limit: a failed run that someone retries is no longer tied to its schedule,
/// so it does not count.
fn count_success(conn: &Connection, run_id: &str, owner: &str) -> Result<(), Error> {
    let trigger = "(project, flow, name) =
        (SELECT r.project, r.flow, a.trigger FROM active_runs a JOIN runs r ON r.id = a.run_id
         WHERE a.run_id = ?1 AND a.owner = ?2)";
    conn.write(
        &format!("UPDATE triggers SET succeeded = succeeded + 1 WHERE {trigger}"),
        [run_id, owner],
    )?;
    conn.write(
        &format!(
            "UPDATE triggers SET due_at = NULL, ended_at = ?3,
                    ended_why = succeeded || ' of its runs succeeded'
             WHERE ended_at IS NULL AND succeeded >= wanted AND {trigger}"
        ),
        params![run_id, owner, now_ms()],
    )?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Fired {
    Started(String),
    /// The flow had an unfinished run, so the occurrence was let go.
    Skipped,
    /// The flow had an unfinished run, so the occurrence waits for it.
    Waiting,
    /// Another process fired that occurrence first.
    Taken,
}

/// The oldest run of a flow that has not finished, replays aside.
fn unfinished_run(conn: &Connection, project: &str, flow: &str) -> Result<Option<String>, Error> {
    Ok(conn.query_row(
        "SELECT MIN(a.run_id) FROM active_runs a JOIN runs r ON r.id = a.run_id
         WHERE r.project = ?1 AND r.flow = ?2 AND r.replay_of IS NULL",
        [project, flow],
        |r| r.get(0),
    )?)
}

struct NewRun<'a> {
    project: &'a str,
    flow: &'a str,
    params: &'a Value,
    /// What started it, the reason of its first transition.
    cause: Option<&'a str>,
    actor: &'a str,
    replay: Option<&'a ReplayInfo>,
}

fn insert_run(conn: &Connection, master: &Key, run: &NewRun<'_>) -> Result<String, Error> {
    let NewRun {
        project,
        flow,
        params,
        cause,
        actor,
        replay,
    } = *run;
    if too_deep(params) {
        return Err(Error::TooDeep("the params".into()));
    }
    let id = ulid::Ulid::generate().to_string();
    let run_key = Key::random()?;
    let params = run_key.seal(params.to_string().as_bytes(), PARAMS_CONTEXT)?;
    let created_at = now_ms();
    let head = chain::start(&chain::RunRecord {
        id: &id,
        project,
        flow,
        params: &params,
        created_at,
        replay,
    });
    conn.write(
        "INSERT INTO runs (id, project, flow, params, created_at, head,
                           replay_of, replay_from, replay_live)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            id,
            project,
            flow,
            params,
            created_at,
            head,
            replay.map(|r| &r.run),
            replay.and_then(|r| r.from.as_ref()),
            replay.is_some_and(|r| r.live),
        ],
    )?;
    conn.write("INSERT INTO active_runs (run_id) VALUES (?1)", [&id])?;
    conn.write(
        "INSERT INTO run_keys (run_id, key) VALUES (?1, ?2)",
        params![
            id,
            master.seal(run_key.as_bytes(), &keys::run_context(&id))?
        ],
    )?;
    append(
        conn,
        &run_key,
        &Transition {
            run_id: &id,
            task: None,
            attempt: 0,
            state: RunState::Running.as_str(),
            reason: cause,
            actor: Actor::named(actor),
            output: None,
            labels: &[],
        },
        &[],
    )?;
    Ok(id)
}

fn run_state(conn: &Connection, run_id: &str) -> Result<Option<RunState>, Error> {
    let state: Option<String> = conn
        .query_row(
            "SELECT state FROM transitions WHERE run_id = ?1 AND task IS NULL
             ORDER BY seq DESC LIMIT 1",
            [run_id],
            |r| r.get(0),
        )
        .optional()?;
    state.map(|s| parse(&s)).transpose()
}

/// Fails with [`Error::LeaseLost`] unless `owner` holds the run. Meant for a
/// transaction that already took the write lock.
pub(crate) fn ensure_owner(conn: &Connection, run_id: &str, owner: &str) -> Result<(), Error> {
    let fact = format!("{owner} holds {run_id}");
    if conn.is_known(&fact) {
        return Ok(());
    }
    let holds: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM active_runs WHERE run_id = ?1 AND owner = ?2)",
        [run_id, owner],
        |r| r.get(0),
    )?;
    if !holds {
        return Err(Error::LeaseLost(run_id.into()));
    }
    conn.note(fact);
    Ok(())
}

/// A sealed column as the bytes it holds. A value someone wrote by hand as
/// text reads as its bytes too, so `verify` sees a changed value and not a
/// type error.
fn stored_bytes(row: &Row, i: usize) -> sql::Result<Option<Vec<u8>>> {
    Ok(match row.get(i)? {
        sql::Value::Null => None,
        sql::Value::Blob(bytes) => Some(bytes),
        sql::Value::Text(text) => Some(text.into_bytes()),
        other => Some(format!("{other:?}").into_bytes()),
    })
}

/// The replay in three columns of a row of `runs` from `first` on.
fn replay_at(row: &Row, first: usize) -> sql::Result<Option<ReplayInfo>> {
    let Some(run) = row.get(first)? else {
        return Ok(None);
    };
    Ok(Some(ReplayInfo {
        run,
        from: row.get(first + 1)?,
        live: row.get(first + 2)?,
    }))
}

/// Where a run comes from, in two columns of a row of `runs` from `first` on.
fn pulled_at(row: &Row, first: usize) -> sql::Result<Option<Pulled>> {
    let Some(at) = row.get(first + 1)? else {
        return Ok(None);
    };
    Ok(Some(Pulled {
        from: key_at(row, first)?,
        at,
    }))
}

/// The usage in three columns of a row from `first` on.
fn usage_at(row: &Row, first: usize) -> sql::Result<Option<Usage>> {
    Ok(match (row.get(first)?, row.get(first + 1)?) {
        (Some(input_tokens), Some(output_tokens)) => Some(Usage {
            input_tokens,
            output_tokens,
            cost: row.get(first + 2)?,
        }),
        _ => None,
    })
}

const STEP_COLUMNS: &str = "task, attempt, name, nth, request, answer, error, started_at, took_ms,
                            input_tokens, output_tokens, cost";

/// What the hash chain covers of a step, from a row with [`STEP_COLUMNS`].
fn step_content(row: &Row) -> sql::Result<Value> {
    let task: String = row.get(0)?;
    let name: String = row.get(2)?;
    let request = stored_bytes(row, 4)?.unwrap_or_default();
    let answer = stored_bytes(row, 5)?;
    let error = stored_bytes(row, 6)?;
    let record = chain::StepRecord {
        task: &task,
        attempt: row.get(1)?,
        name: &name,
        nth: row.get(3)?,
        request: &request,
        answer: answer.as_deref(),
        error: error.as_deref(),
        started_at: row.get(7)?,
        took_ms: row.get(8)?,
        input_tokens: row.get(9)?,
        output_tokens: row.get(10)?,
        cost: row.get(11)?,
    };
    Ok(record.content())
}

/// The content of the steps that no transition covers yet, oldest first.
fn uncovered_steps(conn: &Connection, run_id: &str) -> Result<Vec<Value>, Error> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {STEP_COLUMNS} FROM steps WHERE run_id = ?1 AND transition IS NULL ORDER BY seq"
    ))?;
    let steps = stmt.query_map([run_id], step_content)?;
    Ok(steps.collect::<Result<_, _>>()?)
}

/// The steps of a run as `(seq, content)` by the transition that covers them,
/// and the `seq` of those that none covers yet.
#[allow(clippy::type_complexity)]
fn steps_by_transition(
    conn: &Connection,
    run_id: &str,
) -> Result<(BTreeMap<i64, Vec<(i64, Value)>>, Vec<i64>), Error> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {STEP_COLUMNS}, seq, transition FROM steps WHERE run_id = ?1 ORDER BY seq"
    ))?;
    let mut rows = stmt.query([run_id])?;
    let mut covered: BTreeMap<i64, Vec<(i64, Value)>> = BTreeMap::new();
    let mut uncovered = Vec::new();
    while let Some(r) = rows.next()? {
        let seq = r.get(12)?;
        match r.get(13)? {
            Some(transition) => covered
                .entry(transition)
                .or_default()
                .push((seq, step_content(&r)?)),
            None => uncovered.push(seq),
        }
    }
    Ok((covered, uncovered))
}

/// Signs the head that the run has now.
fn sign_end(conn: &Connection, run_id: &str, signer: &Identity) -> Result<(), Error> {
    let head: String = conn.query_row("SELECT head FROM runs WHERE id = ?1", [run_id], |r| {
        r.get(0)
    })?;
    let signature = signer.sign(sign::END, &end_to_sign(run_id, &head));
    conn.write(
        "UPDATE runs SET signer = ?2, signature = ?3 WHERE id = ?1",
        params![
            run_id,
            signer.public_key().to_string(),
            signature.to_string()
        ],
    )?;
    Ok(())
}

fn end_to_sign(run_id: &str, head: &str) -> Vec<u8> {
    json!([run_id, head]).to_string().into_bytes()
}

/// Why a signature does not count, if so. `may_sign` says whose do.
fn doubt(
    purpose: &str,
    message: &[u8],
    signer: &str,
    signature: &str,
    may_sign: impl FnOnce(&PublicKey) -> bool,
) -> Option<Doubt> {
    let (Ok(key), Ok(signature)) = (signer.parse::<PublicKey>(), signature.parse()) else {
        return Some(Doubt::Forged);
    };
    if !key.signed(purpose, message, &signature) {
        return Some(Doubt::Forged);
    }
    (!may_sign(&key)).then_some(Doubt::UnknownKey(key))
}

/// The output that waits for a person to decide on `task`, if it does.
fn waiting_output(conn: &Connection, run_id: &str, task: &str) -> Result<Option<String>, Error> {
    let last: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT state, output FROM transitions WHERE run_id = ?1 AND task = ?2
             ORDER BY seq DESC LIMIT 1",
            [run_id, task],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    Ok(last.and_then(|(state, output)| {
        let waits = state == TaskState::Waiting.as_str();
        output.filter(|_| waits)
    }))
}

/// A request of a person as stored, with its reason sealed.
struct StoredRequest {
    request: Request,
    reason: Option<Vec<u8>>,
    signer: String,
    signature: String,
}

impl StoredRequest {
    /// Whether it can have led to `state` of `task`. Only an approval verifies an
    /// output, and only the one it is about.
    fn allows(&self, task: Option<&str>, state: &str, output: Option<&str>) -> bool {
        state != TaskState::Verified.as_str()
            || (self.request.action == Control::Approve.as_str()
                && self.request.task.as_deref() == task
                && self.request.output.as_deref() == output)
    }

    /// What the hash chain covers of it.
    fn content(&self) -> Value {
        chain::RequestRecord {
            action: &self.request.action,
            task: self.request.task.as_deref(),
            output: self.request.output.as_deref(),
            actor: &self.request.actor,
            reason: self.reason.as_deref(),
            reason_id: self.request.reason_id.as_deref(),
            requested_at: self.request.requested_at,
            signer: &self.signer,
            signature: &self.signature,
        }
        .content()
    }
}

/// The requests of a run by their id, only those that match `filter`, a piece of SQL.
fn requests(
    conn: &Connection,
    run_id: &str,
    filter: &str,
) -> Result<BTreeMap<i64, StoredRequest>, Error> {
    let mut stmt = conn.prepare(&format!(
        "SELECT id, action, task, output, actor, reason, requested_at, reason_id, signer,
                signature
         FROM controls WHERE run_id = ?1 {filter}"
    ))?;
    let rows = stmt.query_map([run_id], |r| {
        let request = StoredRequest {
            request: Request {
                run: run_id.into(),
                action: r.get(1)?,
                task: r.get(2)?,
                output: r.get(3)?,
                actor: r.get(4)?,
                reason_id: r.get(7)?,
                requested_at: r.get(6)?,
            },
            reason: stored_bytes(r, 5)?,
            signer: r.get(8)?,
            signature: r.get(9)?,
        };
        Ok((r.get(0)?, request))
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// Adds a transition, the verdicts that lead to it and the steps stored since
/// the one before it at the end of the run's hash chain, and moves the run's
/// head to it. Meant for a transaction that already took the write lock, so
/// the chain never forks. The reason and the feedback are sealed with `key`,
/// the run's key.
fn append(
    conn: &Connection,
    key: &Key,
    t: &Transition<'_>,
    verdicts: &[NewVerdict],
) -> Result<(), Error> {
    let task = match (t.task, verdicts.is_empty()) {
        (Some(task), _) => task,
        (None, true) => "",
        (None, false) => return Err(Error::Corrupt("verdicts without a task".into())),
    };
    let (prev, has_steps): (String, bool) = conn.query_row(
        "SELECT head, EXISTS (SELECT 1 FROM steps WHERE run_id = ?1 AND transition IS NULL)
         FROM runs WHERE id = ?1",
        [t.run_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let at = now_ms();
    let reason = seal_text(key, t.reason, REASON_CONTEXT)?;
    let feedback: Vec<Option<Vec<u8>>> = verdicts
        .iter()
        .map(|v| match &v.verdict {
            Verdict::Pass => Ok(None),
            Verdict::Note(feedback) | Verdict::Reject(feedback) => {
                seal_text(key, Some(feedback), FEEDBACK_CONTEXT)
            }
        })
        .collect::<Result<_, Error>>()?;
    let records: Vec<chain::VerdictRecord<'_>> = verdicts
        .iter()
        .zip(&feedback)
        .map(|(v, feedback)| chain::VerdictRecord {
            task,
            attempt: t.attempt,
            verifier: &v.verifier,
            passed: v.verdict.passes(),
            feedback: feedback.as_deref(),
            took_ms: v.took_ms,
            at,
        })
        .collect();
    let contents: Vec<Value> = records.iter().map(chain::VerdictRecord::content).collect();
    let labels = (!t.labels.is_empty()).then(|| Value::from(t.labels).to_string());
    let request = match t.actor.request {
        Some(id) => requests(conn, t.run_id, &format!("AND id = {id}"))?
            .get(&id)
            .map(StoredRequest::content),
        None => None,
    };
    let link = chain::Link {
        run_id: t.run_id,
        task: t.task,
        attempt: t.attempt,
        state: t.state,
        reason: reason.as_deref(),
        actor: t.actor.name,
        request: request.as_ref(),
        output: t.output,
        labels: labels.as_deref(),
        at,
    };
    let covered = if has_steps {
        uncovered_steps(conn, t.run_id)?
    } else {
        Vec::new()
    };
    let hash = chain::link(&prev, &link, &contents, &covered);
    conn.write(
        "INSERT INTO transitions (run_id, task, attempt, state, reason, actor, request, output,
                                  labels, at, hash)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            t.run_id,
            t.task,
            t.attempt,
            t.state,
            reason,
            t.actor.name,
            t.actor.request,
            t.output,
            labels,
            at,
            hash
        ],
    )?;
    // Nobody else writes meanwhile, so the newest transition is the one above.
    if has_steps {
        conn.write(
            "UPDATE steps SET transition = (SELECT MAX(seq) FROM transitions)
             WHERE run_id = ?1 AND transition IS NULL",
            [t.run_id],
        )?;
    }
    let mut stmt = conn.prepare(
        "INSERT INTO verdicts (run_id, transition, task, attempt, verifier, passed, feedback,
                               took_ms, at)
         VALUES (?1, (SELECT MAX(seq) FROM transitions), ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
    )?;
    for v in &records {
        stmt.write(params![
            t.run_id, v.task, v.attempt, v.verifier, v.passed, v.feedback, v.took_ms, v.at,
        ])?;
    }
    conn.write(
        "UPDATE runs SET head = ?2 WHERE id = ?1",
        params![t.run_id, hash],
    )?;
    Ok(())
}

/// True when `value` nests arrays and objects more than [`MAX_NESTING`] deep.
/// It walks with its own stack, so a very deep value cannot overflow the
/// thread's stack, and stops at the first container past the limit.
pub(crate) fn too_deep(value: &Value) -> bool {
    deeper_than(value, MAX_NESTING)
}

pub(crate) fn deeper_than(value: &Value, limit: usize) -> bool {
    let mut stack = vec![(value, 1)];
    while let Some((value, depth)) = stack.pop() {
        let children: Vec<&Value> = match value {
            Value::Array(items) => items.iter().collect(),
            Value::Object(fields) => fields.values().collect(),
            _ => continue,
        };
        if depth > limit {
            return true;
        }
        stack.extend(children.into_iter().map(|child| (child, depth + 1)));
    }
    false
}

fn parse<T: FromStr<Err = String>>(s: &str) -> Result<T, Error> {
    s.parse().map_err(Error::Corrupt)
}

pub(crate) fn now_ms() -> i64 {
    millis(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default(),
    )
}

pub(crate) fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;

    use super::*;

    #[test]
    fn too_deep_matches_what_serde_json_can_read() {
        for depth in [MAX_NESTING, MAX_NESTING + 1] {
            let text = "[".repeat(depth) + &"]".repeat(depth);
            let mut value = Value::Array(Vec::new());
            for _ in 1..depth {
                value = Value::Array(vec![value]);
            }
            let readable = serde_json::from_str::<Value>(&text).is_ok();
            assert_eq!(too_deep(&value), !readable, "depth {depth}");
        }
    }

    const TTL: Duration = Duration::from_secs(60);
    const NO_END: Ends = Ends {
        until: None,
        runs: None,
        successes: None,
    };

    fn store_with_run() -> (Store, String) {
        let mut store = Store::open(":memory:").unwrap();
        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        (store, run)
    }

    /// With a key nobody has an index for, pruning half of a store takes four times as
    /// long for one that is twice as large.
    #[test]
    fn pruning_reads_no_whole_table_for_each_row_that_goes() {
        let store = Store::open(":memory:").unwrap();
        store.conn.execute_batch(PRUNE_INDEXES).unwrap();
        // Of the events only the few that a task waits for are pointed at.
        let mut keys = store
            .conn
            .prepare(
                r#"SELECT 'SELECT 1 FROM ' || child.name || ' WHERE '
                          || group_concat(key."from" || ' = 1', ' AND ')
                   FROM sqlite_master child, pragma_foreign_key_list(child.name) key
                   WHERE key."table" IN ('runs', 'blobs', 'controls', 'transitions')
                   GROUP BY child.name, key.id"#,
            )
            .unwrap();
        let looked_up: Vec<String> = keys
            .query_map(params![], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(looked_up.len() > 10, "{looked_up:?}");
        for query in looked_up {
            let plan: String = store
                .conn
                .query_row(&format!("EXPLAIN QUERY PLAN {query}"), params![], |r| {
                    r.get(3)
                })
                .unwrap();
            assert!(plan.starts_with("SEARCH"), "{query}: {plan}");
        }
    }

    /// Declares one trigger of project `p` that comes due at `next`.
    fn sync(store: &mut Store, flow: &str, name: &str, next: i64, ends: &Ends) {
        let trigger = Trigger {
            name: name.into(),
            title: name,
            next: Next::At(next),
            waits: false,
            ends,
            files: Vec::new(),
        };
        store.sync_triggers("p", flow, &[trigger]).unwrap();
    }

    fn due(store: &mut Store, name: &str) -> Option<i64> {
        store
            .trigger_due(["p", "f", name], Next::Never, None, &NO_END)
            .unwrap()
    }

    /// An occurrence of a trigger of project `p` with no parameters.
    fn occurrence<'a>(
        flow: &'a str,
        name: &'a str,
        due: i64,
        next: impl Into<Option<i64>>,
        overlap: Overlap,
    ) -> Occurrence<'a> {
        Occurrence {
            project: "p",
            flow,
            name,
            cause: name,
            arrived: Arrived::Due(due),
            next: next.into().map_or(Next::Never, Next::At),
            params: &Value::Null,
            overlap,
            ends: &NO_END,
            forgets_runs: false,
        }
    }

    #[test]
    fn an_occurrence_starts_one_run_even_if_it_was_missed() {
        let mut store = Store::open(":memory:").unwrap();
        let name = "cron 0 3 * * * UTC {}".to_string();
        sync(&mut store, "f", &name, 1_000, &NO_END);
        // Restarting with a later due time keeps the overdue one.
        sync(&mut store, "f", &name, 9_000, &NO_END);
        assert_eq!(due(&mut store, &name), Some(1_000));

        let fire = |store: &mut Store| {
            let occurrence = occurrence("f", &name, 1_000, Some(9_000), Overlap::Allow);
            store.fire_trigger(&occurrence).unwrap()
        };
        let Fired::Started(run) = fire(&mut store) else {
            panic!("the first attempt starts a run");
        };
        assert_eq!(fire(&mut store), Fired::Taken);
        assert_eq!(due(&mut store, &name), Some(9_000));
        assert_eq!(
            store.free_runs("p").unwrap(),
            vec![(run.clone(), "f".into())]
        );
        assert_eq!(
            store.history(&run).unwrap()[0].reason.as_deref(),
            Some(name.as_str())
        );

        store.sync_triggers("p", "f", &[]).unwrap();
        assert_eq!(due(&mut store, &name), None);
    }

    #[test]
    fn an_unfinished_run_skips_or_holds_back_the_next_occurrence() {
        let mut store = Store::open(":memory:").unwrap();
        let name = "cron * * * * * UTC {}".to_string();
        sync(&mut store, "f", &name, 1_000, &NO_END);
        let fire = |store: &mut Store, due, overlap| {
            let occurrence = occurrence("f", &name, due, Some(due + 1_000), overlap);
            store.fire_trigger(&occurrence).unwrap()
        };
        let Fired::Started(first) = fire(&mut store, 1_000, Overlap::Skip) else {
            panic!("a flow with no unfinished run starts one");
        };

        assert_eq!(fire(&mut store, 2_000, Overlap::Wait), Fired::Waiting);
        assert_eq!(due(&mut store, &name), Some(2_000));
        assert_eq!(fire(&mut store, 2_000, Overlap::Skip), Fired::Skipped);
        assert_eq!(due(&mut store, &name), Some(3_000));
        assert!(matches!(
            fire(&mut store, 3_000, Overlap::Allow),
            Fired::Started(_)
        ));

        assert!(store.free_runs("p").unwrap().contains(&(first, "f".into())));

        // Unfinished runs of another flow do not count.
        sync(&mut store, "g", &name, 1_000, &NO_END);
        let fired = store
            .fire_trigger(&occurrence("g", &name, 1_000, None, Overlap::Skip))
            .unwrap();
        assert!(matches!(fired, Fired::Started(_)));
    }

    /// Fires the trigger `daily` of flow `f` at `at`, and it would come due next
    /// a thousand later.
    fn fire_daily(store: &mut Store, at: i64, ends: &Ends) -> String {
        let occurrence = Occurrence {
            ends,
            ..occurrence("f", "daily", at, Some(at + 1_000), Overlap::Allow)
        };
        match store.fire_trigger(&occurrence).unwrap() {
            Fired::Started(run) => run,
            other => panic!("it did not start a run: {other:?}"),
        }
    }

    fn succeed(store: &mut Store, run: &str) {
        assert!(store.claim_run(run, "a", TTL).unwrap());
        let last = Transition {
            run_id: run,
            task: None,
            attempt: 0,
            state: RunState::Succeeded.as_str(),
            reason: None,
            actor: Actor::named("scheduler"),
            output: None,
            labels: &[],
        };
        assert!(store.finish_run(&last, "a").unwrap());
    }

    #[test]
    fn a_schedule_that_started_enough_runs_ends_until_it_may_start_more() {
        let mut store = Store::open(":memory:").unwrap();
        let two = Ends {
            runs: Some(2),
            ..NO_END
        };
        sync(&mut store, "f", "daily", 1_000, &two);
        fire_daily(&mut store, 1_000, &two);
        assert_eq!(due(&mut store, "daily"), Some(2_000));
        fire_daily(&mut store, 2_000, &two);
        assert_eq!(due(&mut store, "daily"), None);
        assert_eq!(store.next_schedule("p").unwrap(), None);

        // A restart of the daemon does not bring it back, and a larger limit does.
        sync(&mut store, "f", "daily", 9_000, &two);
        let [ended] = &store.schedules().unwrap()[..] else {
            panic!("there is one schedule");
        };
        assert_eq!((ended.started, ended.next_run), (2, None));
        assert_eq!(ended.ended_why.as_deref(), Some("it has started 2 runs"));
        assert!(ended.ended_at.is_some());
        let three = Ends {
            runs: Some(3),
            ..NO_END
        };
        sync(&mut store, "f", "daily", 9_000, &three);
        assert_eq!(due(&mut store, "daily"), Some(9_000));
        assert_eq!(store.schedules().unwrap()[0].ended_why, None);
    }

    #[test]
    fn a_schedule_ends_with_the_run_that_succeeds() {
        let mut store = Store::open(":memory:").unwrap();
        let once = Ends {
            successes: Some(1),
            ..NO_END
        };
        sync(&mut store, "f", "daily", 1_000, &once);
        let first = fire_daily(&mut store, 1_000, &once);
        assert_eq!(due(&mut store, "daily"), Some(2_000));
        // Whoever finishes the run ends the schedule, without knowing about it.
        succeed(&mut store, &first);
        assert_eq!(due(&mut store, "daily"), None);
        let entry = store.schedules().unwrap().remove(0);
        assert_eq!((entry.started, entry.succeeded), (1, 1));
        assert_eq!(entry.ended_why.as_deref(), Some("1 of its runs succeeded"));
    }

    #[test]
    fn a_missed_occurrence_before_the_end_date_still_fires() {
        let mut store = Store::open(":memory:").unwrap();
        let ends = Ends {
            until: Some((Timestamp::from_millisecond(1_500).unwrap(), "then".into())),
            ..NO_END
        };
        sync(&mut store, "f", "daily", 1_000, &ends);
        sync(&mut store, "f", "daily", 9_000, &ends);
        assert_eq!(due(&mut store, "daily"), Some(1_000));
        fire_daily(&mut store, 1_000, &ends);
        let entry = store.schedules().unwrap().remove(0);
        assert_eq!(entry.ended_why.as_deref(), Some("it was set until then"));
    }

    #[test]
    fn a_schedule_that_a_task_ended_waits_for_someone_to_begin_it_again() {
        let mut store = Store::open(":memory:").unwrap();
        sync(&mut store, "f", "daily", 1_000, &NO_END);
        let run = fire_daily(&mut store, 1_000, &NO_END);
        store.end_schedule_of(&run, "check").unwrap();
        sync(&mut store, "f", "daily", 9_000, &NO_END);
        assert_eq!(due(&mut store, "daily"), None);
        let why = store.schedules().unwrap().remove(0).ended_why.unwrap();
        assert_eq!(why, format!("ended by `check` of run {run}"));

        assert_eq!(store.restart_schedules("p", "f").unwrap(), 1);
        let again = store.trigger_due(["p", "f", "daily"], Next::At(5_000), None, &NO_END);
        assert_eq!(again.unwrap(), Some(5_000));
        assert_eq!(store.schedules().unwrap()[0].started, 0);
    }

    #[test]
    fn the_params_of_a_schedule_are_not_readable_in_its_name() {
        let store = Store::open(":memory:").unwrap();
        let schedule = |params| Schedule::cron("0 3 * * *", "UTC").unwrap().params(params);
        let name = |params| store.trigger_name(&schedule(params)).unwrap();
        let ana = name(serde_json::json!({ "patient": "ana" }));
        assert!(!ana.contains("ana") && !ana.contains("patient"), "{ana}");
        assert_ne!(ana, name(serde_json::json!({ "patient": "eva" })));
        assert_eq!(name(serde_json::json!({})), "cron 0 3 * * * UTC");
    }

    #[test]
    fn one_supervisor_at_a_time_and_a_lapsed_one_is_replaced() {
        let store = Store::open(":memory:").unwrap();
        assert!(!store.supervised().unwrap());
        assert!(store.claim_supervisor("a", TTL).unwrap());
        assert!(
            store.claim_supervisor("a", TTL).unwrap(),
            "the owner renews"
        );
        assert!(!store.claim_supervisor("b", TTL).unwrap());
        assert!(store.supervised().unwrap());

        assert!(store.claim_supervisor("a", Duration::ZERO).unwrap());
        assert!(
            !store.supervised().unwrap(),
            "a lapsed lease supervises nothing"
        );
        assert!(store.claim_supervisor("b", TTL).unwrap());
    }

    #[test]
    fn a_daemon_that_died_stops_serving_once_its_lease_lapses() {
        let mut store = Store::open(":memory:").unwrap();
        let minute = Duration::from_secs(60);
        let flows = |names: &'static [&'static str]| names.iter().map(|flow| ("p", *flow));
        store.serve_flows("alive", flows(&["b"]), minute).unwrap();
        store.serve_flows("another", flows(&["b"]), minute).unwrap();
        store
            .serve_flows("dead", flows(&["a", "b"]), Duration::ZERO)
            .unwrap();
        let trigger = |name: &'static str, next| Trigger {
            name: name.into(),
            title: name,
            next: Next::At(next),
            waits: false,
            ends: &NO_END,
            files: Vec::new(),
        };
        let due = [trigger("later", 90), trigger("soon", 30)];
        store.sync_triggers("p", "b", &due).unwrap();
        let served = ServedFlow {
            project: "p".into(),
            flow: "b".into(),
            next_run: Some(30),
        };
        assert_eq!(store.served_flows().unwrap(), [served]);

        store.stop_serving("alive").unwrap();
        assert!(store.start("p", "b", &Value::Null, "ana", false).is_ok());
        store.stop_serving("another").unwrap();
        let refused = store.start("p", "b", &Value::Null, "ana", true);
        assert!(matches!(refused, Err(Error::NotServed { .. })));
    }

    #[test]
    fn the_next_schedule_of_a_project_is_its_earliest_trigger() {
        let mut store = Store::open(":memory:").unwrap();
        assert_eq!(store.next_schedule("p").unwrap(), None);
        sync(&mut store, "f", "a", 5_000, &NO_END);
        sync(&mut store, "g", "b", 2_000, &NO_END);
        let elsewhere = Trigger {
            name: "c".into(),
            title: "c",
            next: Next::At(1_000),
            waits: false,
            ends: &NO_END,
            files: Vec::new(),
        };
        store.sync_triggers("other", "f", &[elsewhere]).unwrap();
        assert_eq!(store.next_schedule("p").unwrap(), Some(2_000));
    }

    #[test]
    fn a_run_has_one_owner_at_a_time() {
        let (store, run) = store_with_run();
        assert!(store.claim_run(&run, "a", TTL).unwrap());
        assert!(!store.claim_run(&run, "b", TTL).unwrap());
        store.release_run(&run, "b").unwrap();
        assert!(
            !store.claim_run(&run, "b", TTL).unwrap(),
            "only the owner releases"
        );
        store.release_run(&run, "a").unwrap();
        assert!(store.claim_run(&run, "b", TTL).unwrap());
    }

    #[test]
    fn an_expired_lease_can_be_taken_and_the_old_owner_notices() {
        let (store, run) = store_with_run();
        assert!(store.claim_run(&run, "a", Duration::ZERO).unwrap());
        assert!(store.claim_run(&run, "b", TTL).unwrap());
        assert!(!store.renew_run(&run, "a", TTL).unwrap());
        assert!(store.renew_run(&run, "b", TTL).unwrap());
    }

    #[test]
    fn a_run_that_waits_for_a_person_is_free_again_once_a_request_arrives() {
        let (mut store, run) = store_with_run();
        let free = |store: &Store| store.free_runs("p").unwrap().len();
        assert_eq!(free(&store), 1);
        let waiting = Transition {
            run_id: &run,
            task: None,
            attempt: 0,
            state: "waiting",
            reason: None,
            actor: Actor::named("scheduler"),
            output: None,
            labels: &[],
        };
        assert!(store.claim_run(&run, "a", TTL).unwrap());
        store.record(&waiting, "a").unwrap();
        store.release_run(&run, "a").unwrap();
        assert_eq!(free(&store), 0);

        store
            .request(&run, crate::Control::Approve, Some("t"), "ops", None)
            .unwrap();
        assert_eq!(free(&store), 1);
    }

    #[test]
    fn a_run_is_free_when_it_is_time_to_ask_unless_it_is_paused() {
        let (mut store, run) = store_with_run();
        let wait = crate::WaitUntil::every(Duration::from_secs(60));
        let ask = |store: &mut Store, every| {
            assert!(store.claim_run(&run, "a", TTL).unwrap());
            store.begin_ask([&run, "t", "a"], &wait).unwrap();
            assert!(store.ask_again(&run, "t", every).unwrap().is_some());
            store.release_run(&run, "a").unwrap();
        };
        let free_as = |store: &mut Store, state| {
            assert!(store.claim_run(&run, "a", TTL).unwrap());
            let transition = Transition {
                run_id: &run,
                task: None,
                attempt: 0,
                state,
                reason: None,
                actor: Actor::named("scheduler"),
                output: None,
                labels: &[],
            };
            store.record(&transition, "a").unwrap();
            store.release_run(&run, "a").unwrap();
            !store.free_runs("p").unwrap().is_empty()
        };
        ask(&mut store, wait.every);
        assert!(!free_as(&mut store, "waiting"), "not before its time");
        ask(&mut store, Duration::ZERO);
        assert!(free_as(&mut store, "waiting"));
        assert!(!free_as(&mut store, "paused"));
    }

    /// Someone who changes a transition and gives it a matching hash still
    /// breaks the chain at the next transition, which names the old hash.
    #[test]
    fn a_changed_transition_with_a_recomputed_hash_breaks_the_next_one() {
        let (store, run) = store_with_run();
        assert!(store.claim_run(&run, "a", TTL).unwrap());
        for state in ["pending", "running"] {
            let t = Transition {
                run_id: &run,
                task: Some("t"),
                attempt: 0,
                state,
                reason: None,
                actor: Actor::named("scheduler"),
                output: None,
                labels: &[],
            };
            store.record(&t, "a").unwrap();
        }
        let history = store.history(&run).unwrap();
        let (first, edited, next) = (&history[0], &history[1], &history[2]);
        let prev: String = store
            .conn
            .query_row(
                "SELECT hash FROM transitions WHERE seq = ?1",
                [first.seq],
                |r| r.get(0),
            )
            .unwrap();
        let forged = chain::link(
            &prev,
            &chain::Link {
                run_id: &run,
                task: Some("t"),
                attempt: 0,
                state: "cancelled",
                reason: None,
                actor: "scheduler",
                request: None,
                output: None,
                labels: None,
                at: edited.at,
            },
            &[],
            &[],
        );
        store
            .conn
            .execute(
                "UPDATE transitions SET state = 'cancelled', hash = ?2 WHERE seq = ?1",
                params![edited.seq, forged],
            )
            .unwrap();
        assert_eq!(
            store.verify(&run).unwrap(),
            Some(Break::Transition(next.seq))
        );
    }

    #[test]
    fn a_paused_run_is_free_again_once_a_request_arrives() {
        let (mut store, run) = store_with_run();
        let free = |store: &Store| store.free_runs("p").unwrap().len();
        let paused = Transition {
            run_id: &run,
            task: None,
            attempt: 0,
            state: "paused",
            reason: None,
            actor: Actor::named("user:ops"),
            output: None,
            labels: &[],
        };
        assert!(store.claim_run(&run, "a", TTL).unwrap());
        store.record(&paused, "a").unwrap();
        store.release_run(&run, "a").unwrap();
        assert_eq!(free(&store), 0);

        store
            .request(&run, crate::Control::Resume, None, "ops", None)
            .unwrap();
        assert_eq!(free(&store), 1);
    }

    #[test]
    fn a_run_is_not_stuck_while_a_process_holds_it() {
        let (mut store, run) = store_with_run();
        let state = |store: &Store| store.run_state(&run).unwrap();
        assert!(store.claim_run(&run, "a", TTL).unwrap());
        let before = state(&store);
        assert!(!store.mark_stuck(&run, "the disk is full").unwrap());
        assert_eq!(state(&store), before);

        store.release_run(&run, "a").unwrap();
        assert!(store.mark_stuck(&run, "the disk is full").unwrap());
        assert_eq!(state(&store), Some(RunState::Stuck));
        assert!(!store.cancel_stuck(&run).unwrap(), "nobody asked for it");
    }

    /// A store in a folder of its own, so its key file lands next to it.
    fn store_in(dir: &tempfile::TempDir) -> Store {
        Store::open(dir.path().join("store.db")).unwrap()
    }

    fn key_file(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join("store.db.key")
    }

    #[test]
    fn the_master_key_is_made_when_the_first_run_needs_it() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_in(&dir);
        assert_eq!(store.key_location().unwrap(), None);
        assert!(!key_file(&dir).exists());

        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        assert_eq!(
            store.key_location().unwrap(),
            Some(KeyLocation::File(key_file(&dir)))
        );
        let first = store.run_key(&run).unwrap();
        let other = store.create_run("p", "f", &Value::Null, None).unwrap();
        assert_ne!(
            first.as_bytes(),
            store.run_key(&other).unwrap().as_bytes(),
            "each run has its own key"
        );

        // Another process finds the same key next to the store.
        let reopened = store_in(&dir);
        assert_eq!(reopened.run_key(&run).unwrap().as_bytes(), first.as_bytes());
    }

    #[test]
    fn a_missing_or_foreign_master_key_is_a_clear_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_in(&dir);
        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        let saved = std::fs::read(key_file(&dir)).unwrap();

        std::fs::remove_file(key_file(&dir)).unwrap();
        let err = store_in(&dir).run_key(&run).unwrap_err().to_string();
        assert!(
            err.contains("is not in") && err.contains("vetflow key restore"),
            "{err}"
        );

        // A key file for this store's id with another key in it.
        let text = String::from_utf8(saved).unwrap();
        let header: Vec<&str> = text.lines().take(2).collect();
        std::fs::write(
            key_file(&dir),
            format!("{}\n{}\n{}\n", header[0], header[1], "ab".repeat(32)),
        )
        .unwrap();
        let err = store_in(&dir).run_key(&run).unwrap_err().to_string();
        assert!(err.contains("not the one of this store"), "{err}");
    }

    #[test]
    fn a_shredded_key_is_not_remembered_from_an_earlier_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_in(&dir);
        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        store.begin().unwrap();
        let key = *store.run_key(&run).unwrap().as_bytes();
        assert_eq!(store.run_key(&run).unwrap().as_bytes(), &key);
        store.commit().unwrap();
        store_in(&dir)
            .conn
            .execute("DELETE FROM run_keys WHERE run_id = ?1", [&run])
            .unwrap();
        assert!(matches!(store.run_key(&run), Err(Error::RunKeyGone(_))));
        store.begin().unwrap();
        assert!(matches!(store.run_key(&run), Err(Error::RunKeyGone(_))));
        store.roll_back();
    }

    #[test]
    fn rotating_the_master_key_keeps_every_run_key() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_in(&dir);
        let runs: Vec<String> = (0..3)
            .map(|_| store.create_run("p", "f", &Value::Null, None).unwrap())
            .collect();
        let before: Vec<[u8; 32]> = runs
            .iter()
            .map(|r| *store.run_key(r).unwrap().as_bytes())
            .collect();
        let old_file = std::fs::read(key_file(&dir)).unwrap();

        store.rotate_key().unwrap();
        assert_ne!(std::fs::read(key_file(&dir)).unwrap(), old_file);
        let reopened = store_in(&dir);
        for (run, key) in runs.iter().zip(&before) {
            assert_eq!(reopened.run_key(run).unwrap().as_bytes(), key);
        }
        assert!(!dir.path().join("store.db.key.next").exists());
    }

    #[test]
    fn a_rotation_that_stopped_after_the_store_changed_finishes_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_in(&dir);
        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        let key = *store.run_key(&run).unwrap().as_bytes();
        let old_file = std::fs::read(key_file(&dir)).unwrap();
        store.rotate_key().unwrap();
        // As if the process died after sealing the keys again but before
        // the new master key replaced the old one.
        std::fs::rename(key_file(&dir), dir.path().join("store.db.key.next")).unwrap();
        std::fs::write(key_file(&dir), old_file).unwrap();

        let reopened = store_in(&dir);
        assert_eq!(reopened.run_key(&run).unwrap().as_bytes(), &key);
        assert!(!dir.path().join("store.db.key.next").exists());
        assert_eq!(store_in(&dir).run_key(&run).unwrap().as_bytes(), &key);
    }

    #[test]
    fn a_rotation_that_fails_halfway_leaves_the_old_key_working() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_in(&dir);
        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        let key = *store.run_key(&run).unwrap().as_bytes();
        let broken = store.create_run("p", "f", &Value::Null, None).unwrap();
        store
            .conn
            .execute(
                "UPDATE run_keys SET key = x'00' WHERE run_id = ?1",
                [&broken],
            )
            .unwrap();
        assert!(store.rotate_key().is_err());
        assert_eq!(store_in(&dir).run_key(&run).unwrap().as_bytes(), &key);
    }

    #[test]
    fn a_backup_brings_a_lost_master_key_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store_in(&dir);
        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        let key = *store.run_key(&run).unwrap().as_bytes();
        let backup = dir.path().join("backup.key");
        store.backup_key(&backup).unwrap();
        assert!(store.backup_key(&backup).is_err(), "never overwrites");

        std::fs::remove_file(key_file(&dir)).unwrap();
        let mut lost = store_in(&dir);
        assert!(lost.run_key(&run).is_err());
        assert_eq!(
            lost.restore_key(&backup).unwrap(),
            KeyLocation::File(key_file(&dir))
        );
        assert_eq!(lost.run_key(&run).unwrap().as_bytes(), &key);

        // A file that names this store but holds another key is refused.
        let text = std::fs::read_to_string(&backup).unwrap();
        let header: Vec<&str> = text.lines().take(2).collect();
        let forged = dir.path().join("forged.key");
        std::fs::write(
            &forged,
            format!("{}\n{}\n{}\n", header[0], header[1], "cd".repeat(32)),
        )
        .unwrap();
        let err = lost.restore_key(&forged).unwrap_err().to_string();
        assert!(err.contains("does not open this store"), "{err}");

        // The backup of another store is refused.
        let elsewhere = tempfile::tempdir().unwrap();
        let mut other = store_in(&elsewhere);
        other.create_run("p", "f", &Value::Null, None).unwrap();
        assert!(other.restore_key(&backup).is_err());
    }

    #[test]
    fn pruning_a_run_deletes_its_key() {
        let mut store = Store::open(":memory:").unwrap();
        let run = store.create_run("p", "f", &Value::Null, None).unwrap();
        assert!(store.claim_run(&run, "a", TTL).unwrap());
        let last = Transition {
            run_id: &run,
            task: None,
            attempt: 0,
            state: "succeeded",
            reason: None,
            actor: Actor::named("scheduler"),
            output: None,
            labels: &[],
        };
        assert!(store.finish_run(&last, "a").unwrap());
        store.prune(i64::MAX, false).unwrap();
        let keys: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM run_keys", params![], |r| r.get(0))
            .unwrap();
        assert_eq!(keys, 0);
    }

    #[test]
    fn a_process_that_lost_the_run_can_no_longer_write_to_it() {
        let (mut store, run) = store_with_run();
        let started = Transition {
            run_id: &run,
            task: Some("t"),
            attempt: 1,
            state: "running",
            reason: None,
            actor: Actor::named("scheduler"),
            output: None,
            labels: &[],
        };
        let rejected = NewVerdict {
            verifier: "v".into(),
            verdict: Verdict::Reject("no".into()),
            took_ms: 1,
        };
        assert!(store.claim_run(&run, "a", Duration::ZERO).unwrap());
        store.record(&started, "a").unwrap();
        store
            .request(&run, crate::Control::Cancel, None, "ops", None)
            .unwrap();
        // The lease of `a` ran out while it stalled, and `b` took the run.
        assert!(store.claim_run(&run, "b", TTL).unwrap());

        let lost = |result: Result<(), Error>| matches!(result, Err(Error::LeaseLost(_)));
        assert!(lost(store.record(&started, "a")));
        assert!(lost(store.record_verdicts(&[rejected], &started, "a")));
        assert!(matches!(
            store.take_controls(&run, "a"),
            Err(Error::LeaseLost(_))
        ));
        assert_eq!(store.history(&run).unwrap().len(), 2, "created and started");
        assert!(store.verdicts(&run).unwrap().is_empty());

        store.record(&started, "b").unwrap();
        assert_eq!(
            store.take_controls(&run, "b").unwrap().len(),
            1,
            "the cancel waited for the new owner"
        );
    }

    #[test]
    fn only_the_owner_finishes_a_run_and_it_cannot_be_claimed_again() {
        let (mut store, run) = store_with_run();
        let last = Transition {
            run_id: &run,
            task: None,
            attempt: 0,
            state: "succeeded",
            reason: None,
            actor: Actor::named("scheduler"),
            output: None,
            labels: &[],
        };
        assert!(store.claim_run(&run, "a", TTL).unwrap());
        assert!(!store.finish_run(&last, "b").unwrap());
        assert_eq!(store.run_state(&run).unwrap(), Some(RunState::Running));
        assert!(store.finish_run(&last, "a").unwrap());
        assert_eq!(store.run_state(&run).unwrap(), Some(RunState::Succeeded));
        assert!(!store.claim_run(&run, "b", TTL).unwrap());
    }

    /// Somebody who knows how the chain is built, which these write as the engine does.
    #[test]
    fn what_a_forger_adds_with_a_right_chain_is_not_signed() {
        let me = Identity::generate().unwrap();
        let known = Signers::default().with(me.public_key(), None);
        let verified = |run, request| Transition {
            run_id: run,
            task: Some("draft"),
            attempt: 1,
            state: TaskState::Verified.as_str(),
            reason: None,
            actor: Actor {
                name: "user:ana",
                request,
            },
            output: None,
            labels: &[],
        };
        let add = |store: &Store, t: &Transition<'_>| {
            append(&store.conn, &store.run_key(t.run_id).unwrap(), t, &[]).unwrap();
            assert_eq!(store.verify(t.run_id).unwrap(), None);
        };
        let doubt = |store: &Store, run: &str| {
            let found = store.check_signatures(run, &known).unwrap();
            found.map(|found| found.why)
        };

        let (invented, run) = store_with_run();
        add(&invented, &verified(&run, None));
        assert_eq!(doubt(&invented, &run), Some(Doubt::Unsigned));

        // Ana did sign something, but it was not an approval.
        let (reused, run) = store_with_run();
        let mut reused = reused.signed_by(me.clone());
        reused
            .request(&run, Control::Pause, None, "ana", None)
            .unwrap();
        add(&reused, &verified(&run, Some(1)));
        assert_eq!(doubt(&reused, &run), Some(Doubt::Forged));

        // What ana asked for, as if eva had.
        let (renamed, run) = store_with_run();
        let mut renamed = renamed.signed_by(me.clone());
        renamed
            .request(&run, Control::Pause, None, "ana", None)
            .unwrap();
        let paused = |name| Transition {
            task: None,
            state: RunState::Paused.as_str(),
            actor: Actor {
                name,
                request: Some(1),
            },
            ..verified(&run, None)
        };
        add(&renamed, &paused("user:ana"));
        assert_eq!(doubt(&renamed, &run), None);
        add(&renamed, &paused("user:eva"));
        assert_eq!(doubt(&renamed, &run), Some(Doubt::Forged));

        // An end that somebody else signed.
        let stranger = Identity::generate().unwrap();
        let (theirs, run) = store_with_run();
        let mut theirs = theirs.signed_by(stranger.clone());
        succeed(&mut theirs, &run);
        let unknown = Doubt::UnknownKey(stranger.public_key());
        assert_eq!(doubt(&theirs, &run), Some(unknown));

        // A run that ended, with something else after its end.
        let (ended, run) = store_with_run();
        let mut ended = ended.signed_by(me.clone());
        succeed(&mut ended, &run);
        assert_eq!(doubt(&ended, &run), None);
        add(
            &ended,
            &Transition {
                actor: Actor::named("scheduler"),
                ..verified(&run, None)
            },
        );
        assert_eq!(doubt(&ended, &run), Some(Doubt::Forged));
    }

    #[test]
    fn the_workers_of_a_daemon_that_died_are_gone() {
        let mut store = Store::open(":memory:").unwrap();
        let address = "127.0.0.1:8402".parse().unwrap();
        let ann = |takes: &str| Present {
            name: "ann".into(),
            takes: vec![takes.into()],
        };
        let slots = |store: &Store| store.workers().unwrap()[0].slots;
        let two = [ann("gpu"), ann("cpu")];
        store.has_workers(address, &two, TTL).unwrap();
        assert_eq!(slots(&store), 2);
        assert_eq!(store.workers().unwrap()[0].takes, ["cpu", "gpu"]);
        store.has_workers(address, &two, Duration::ZERO).unwrap();
        assert_eq!(slots(&store), 0);
    }
}
