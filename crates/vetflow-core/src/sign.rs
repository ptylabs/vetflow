//! Who signed what a person asked for and the end of each run. A signature is
//! worth something only for someone who knows its key from elsewhere, so the
//! keys that count are kept in the folder of the user and not in the store.
//! [`crate::Store::check_signatures`] looks at those of a run.

use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::remote::{Identity, PublicKey, Signature};
use crate::{Error, user_folder};

/// What a signature of a request of a person is for.
pub(crate) const REQUEST: &str = "request";
/// What the signature of the end of a run is for.
pub(crate) const END: &str = "end of run";

/// What a person asks for in a run, as they sign it. [`crate::Store::draft`] makes one
/// and [`crate::Store::send`] stores it once it is signed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub run: String,
    /// One of [`crate::Control`].
    pub action: String,
    pub task: Option<String>,
    /// The id of the output that is approved or rejected.
    pub output: Option<String>,
    /// The name of who asks.
    pub actor: String,
    /// The reason, named with [`ReasonKey::id_of`] so that a signature can be checked by
    /// who may not read it.
    pub reason_id: Option<String>,
    /// Unix milliseconds.
    pub requested_at: i64,
}

impl Request {
    /// The caller has looked at it and agrees with all of it.
    pub fn sign(self, identity: &Identity) -> SignedRequest {
        SignedRequest {
            signature: identity.sign(REQUEST, &self.to_sign()),
            signer: identity.public_key(),
            request: self,
        }
    }

    pub(crate) fn to_sign(&self) -> Vec<u8> {
        let content = json!([
            self.run,
            self.action,
            self.task,
            self.output,
            self.actor,
            self.reason_id,
            self.requested_at,
        ]);
        content.to_string().into_bytes()
    }
}

/// A request with the signature of who makes it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedRequest {
    pub request: Request,
    pub signer: PublicKey,
    pub signature: Signature,
}

/// What names the reason of one request. It comes from the key of the run, and the
/// person who signs needs it to see that the request has their reason.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct ReasonKey([u8; 32]);

impl ReasonKey {
    pub(crate) fn new(run_key: &[u8; 32], requested_at: i64) -> Self {
        let run = blake3::derive_key("vetflow 2026 reason of a request", run_key);
        Self(blake3::keyed_hash(&run, &requested_at.to_le_bytes()).into())
    }

    pub fn id_of(&self, reason: &str) -> String {
        blake3::keyed_hash(&self.0, reason.as_bytes())
            .to_hex()
            .to_string()
    }
}

/// The keys whose signatures count here, each with the name of its owner. A key
/// stays when its owner gets another one or may no longer connect, since what they
/// signed before is still theirs.
#[derive(Clone, Debug, Default)]
pub struct Signers(Vec<(PublicKey, Option<String>)>);

impl Signers {
    /// Those in the folder of this user.
    pub fn of_user() -> Result<Self, Error> {
        Self::read(&Self::file()?)
    }

    fn file() -> Result<PathBuf, Error> {
        Ok(user_folder()?.join("signers"))
    }

    /// Adds the key of someone, or one of this user when there is no name.
    pub fn with(mut self, key: PublicKey, name: Option<&str>) -> Self {
        self.0.push((key, name.map(Into::into)));
        self
    }

    /// Adds a key to those in the folder of this user, for good.
    pub fn remember(key: PublicKey, name: Option<&str>) -> Result<(), Error> {
        let file = Self::file()?;
        if Self::read(&file)?.has(&key, name) {
            return Ok(());
        }
        let fail = |err| Error::Remote(format!("cannot write {}: {err}", file.display()));
        // One short line added at once, so two processes never lose one.
        let line = format!("{key} {}\n", name.unwrap_or_default());
        let mut open = std::fs::OpenOptions::new();
        let mut out = open.create(true).append(true).open(&file).map_err(fail)?;
        out.write_all(line.as_bytes()).map_err(fail)
    }

    fn read(file: &Path) -> Result<Self, Error> {
        let fail = |why: String| Error::Remote(format!("cannot read {}: {why}", file.display()));
        let text = match std::fs::read_to_string(file) {
            Ok(text) => text,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(err) => return Err(fail(err.to_string())),
        };
        let mut all = Self::default();
        for line in text.lines() {
            let mut words = line.split_whitespace();
            let Some(key) = words.next() else { continue };
            let key = key
                .parse()
                .map_err(|err| fail(format!("`{line}`, {err}")))?;
            all = all.with(key, words.next());
        }
        Ok(all)
    }

    fn has(&self, key: &PublicKey, name: Option<&str>) -> bool {
        self.0.iter().any(|(k, n)| k == key && n.as_deref() == name)
    }

    /// Whether `key` may sign as `actor`. This user may use any name, since theirs
    /// comes from the system.
    pub(crate) fn accept(&self, key: &PublicKey, actor: &str) -> bool {
        self.has(key, None) || self.has(key, Some(actor))
    }

    /// Whether the owner of `key` is known, whatever their name.
    pub(crate) fn know(&self, key: &PublicKey) -> bool {
        self.0.iter().any(|(k, _)| k == key)
    }
}

/// The first signature of a run that is missing or does not count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Unproven {
    /// The transition that a person made, or none for the end of the run.
    pub transition: Option<i64>,
    #[serde(flatten)]
    pub why: Doubt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "why", content = "key", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Doubt {
    /// Nobody signed it.
    Unsigned,
    /// It is signed for something else.
    Forged,
    /// The signature is good, but its key is of nobody known by that name.
    UnknownKey(PublicKey),
}

impl fmt::Display for Unproven {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.transition {
            Some(seq) => write!(f, "what a person did in transition {seq} ")?,
            None => write!(f, "the end of the run ")?,
        }
        match self.why {
            Doubt::Unsigned => write!(f, "is not signed"),
            Doubt::Forged => write!(f, "has the signature of something else"),
            Doubt::UnknownKey(key) => write!(f, "is signed with a key not known here, {key}"),
        }
    }
}
