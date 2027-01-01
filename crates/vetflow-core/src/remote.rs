//! Channels between two machines that know each other's key. They use the
//! handshake and the frames of the runner channel, but here both sides prove
//! who they are with a key of their own instead of a token.
//!
//! The one that connects sends the first message, sealed for the key it
//! expects at the other side. One that does not hold that key cannot read it,
//! and one that receives a key it does not know closes without a word.

use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use ed25519_dalek::{Signer, SigningKey, VerifyingKey};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use snow::Builder;
use tokio::io::{AsyncRead, AsyncWrite};
use zeroize::Zeroizing;

use crate::channel::{
    self, ChannelError, MAX_FRAME, from_hex, params, read_frame, read_handshake, refused, to_hex,
    write_frame,
};
use crate::{Error, Signers, user_folder};

/// The versions of the conversation this build speaks, oldest first.
const VERSIONS: &[u32] = &[2];
/// Bound to every handshake, so that one of a runner is never taken for this.
const PROLOGUE: &[u8] = b"vetflow remote";

/// The public half of an [`Identity`], written as 64 hexadecimal digits. It is an
/// Ed25519 key, which also gives the X25519 key of the handshake.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PublicKey([u8; 32]);

impl PublicKey {
    /// Refuses the weak keys, those for which anyone can act as the owner.
    fn from_slice(bytes: &[u8]) -> Option<Self> {
        let key = VerifyingKey::try_from(bytes).ok()?;
        (!key.is_weak()).then(|| Self(key.to_bytes()))
    }

    /// Whether the owner of this key signed `message` for `purpose`.
    pub fn signed(&self, purpose: &str, message: &[u8], signature: &Signature) -> bool {
        let Ok(key) = VerifyingKey::from_bytes(&self.0) else {
            return false;
        };
        let signature = ed25519_dalek::Signature::from_bytes(&signature.0);
        key.verify_strict(&to_sign(purpose, message), &signature)
            .is_ok()
    }

    /// The key that the handshake uses for the same person.
    pub(crate) fn for_handshake(&self) -> Result<[u8; 32], ChannelError> {
        let key = VerifyingKey::from_bytes(&self.0).map_err(|_| refused("not a public key"))?;
        Ok(key.to_montgomery().to_bytes())
    }
}

impl fmt::Display for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&to_hex(&self.0))
    }
}

impl From<PublicKey> for String {
    fn from(key: PublicKey) -> Self {
        key.to_string()
    }
}

impl TryFrom<String> for PublicKey {
    type Error = ChannelError;

    fn try_from(text: String) -> Result<Self, ChannelError> {
        text.parse()
    }
}

impl FromStr for PublicKey {
    type Err = ChannelError;

    fn from_str(text: &str) -> Result<Self, ChannelError> {
        from_hex(text)
            .and_then(|bytes| Self::from_slice(&bytes))
            .ok_or_else(|| refused("that is not a public key, which is 64 hexadecimal digits"))
    }
}

/// What only the owner of an [`Identity`] can make, written as 128 hexadecimal digits.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Signature([u8; 64]);

impl From<Signature> for String {
    fn from(signature: Signature) -> Self {
        signature.to_string()
    }
}

impl TryFrom<String> for Signature {
    type Error = ChannelError;

    fn try_from(text: String) -> Result<Self, ChannelError> {
        text.parse()
    }
}

impl fmt::Display for Signature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&to_hex(&self.0))
    }
}

impl FromStr for Signature {
    type Err = ChannelError;

    fn from_str(text: &str) -> Result<Self, ChannelError> {
        from_hex(text)
            .and_then(|bytes| bytes.try_into().ok())
            .map(Self)
            .ok_or_else(|| refused("a signature is 128 hexadecimal digits"))
    }
}

/// The purpose goes with its length, so that what is signed for one is never valid
/// for another.
fn to_sign(purpose: &str, message: &[u8]) -> Vec<u8> {
    let start = format!("vetflow {} {purpose} ", purpose.len());
    [start.as_bytes(), message].concat()
}

/// The key pair that says who a user of this machine is to other machines.
#[derive(Clone)]
pub struct Identity(SigningKey);

impl Identity {
    pub fn generate() -> Result<Self, ChannelError> {
        let mut secret = Zeroizing::new([0; 32]);
        getrandom::fill(secret.as_mut_slice())
            .map_err(|err| refused(&format!("the system gives no random bytes: {err}")))?;
        Ok(Self(SigningKey::from_bytes(&secret)))
    }

    /// The identity kept in `file`, which is made the first time and readable
    /// only by its owner.
    pub fn at(file: &Path) -> Result<Self, ChannelError> {
        if !file.exists() {
            Self::generate()?.write(file)?;
        }
        let text = Zeroizing::new(std::fs::read_to_string(file)?);
        let secret = from_hex(text.trim()).map(Zeroizing::new);
        secret
            .and_then(|secret| SigningKey::try_from(secret.as_slice()).ok())
            .map(Self)
            .ok_or_else(|| {
                refused(&format!(
                    "{} is not the identity of a vetflow user",
                    file.display()
                ))
            })
    }

    /// Leaves the file as it is when another process has just made it, and
    /// nobody ever reads half of one.
    fn write(&self, file: &Path) -> std::io::Result<()> {
        let secret = Zeroizing::new(to_hex(self.0.as_bytes()));
        // Only its owner can read a temporary file.
        let mut draft = tempfile::NamedTempFile::new_in(file.parent().unwrap_or(Path::new(".")))?;
        writeln!(draft, "{}", *secret)?;
        draft.as_file().sync_all()?;
        match draft.persist_noclobber(file) {
            Err(err) if err.error.kind() != std::io::ErrorKind::AlreadyExists => Err(err.error),
            _ => Ok(()),
        }
    }

    /// Signs `message` for `purpose`, a fixed text that says what it is.
    pub fn sign(&self, purpose: &str, message: &[u8]) -> Signature {
        Signature(self.0.sign(&to_sign(purpose, message)).to_bytes())
    }

    /// The private key that the handshake uses for this identity.
    pub(crate) fn for_handshake(&self) -> Zeroizing<[u8; 32]> {
        Zeroizing::new(self.0.to_scalar_bytes())
    }

    pub fn public_key(&self) -> PublicKey {
        PublicKey(self.0.verifying_key().to_bytes())
    }
}

impl Identity {
    /// The one of the user, in their folder of vetflow.
    pub fn of_user() -> Result<Self, Error> {
        let file = user_folder()?.join("identity");
        let own = Self::at(&file).map_err(|err| Error::Remote(format!("your key: {err}")))?;
        // What it signs has to count here also once it is replaced.
        Signers::remember(own.public_key(), None)?;
        Ok(own)
    }
}

/// What someone else may do here.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Role {
    /// See states, times and costs, without any content.
    Viewer,
    /// Also see parameters, outputs, logs and reasons.
    Reader,
    /// Also start, pause, resume, cancel, retry and replay runs.
    Operator,
    /// Also approve and reject outputs, without what an operator does.
    Approver,
    /// Run the tasks that are for other machines, and see only what they read.
    Worker,
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.serialize(f)
    }
}

impl FromStr for Role {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let name = serde::de::value::StrDeserializer::<serde::de::value::Error>::new(text);
        Self::deserialize(name).map_err(|err| err.to_string())
    }
}

/// Another machine, that this user connects to.
#[derive(Clone, Serialize, Deserialize)]
pub struct Host {
    /// With its port, such as `minipc.lan:8401`.
    pub address: String,
    pub key: PublicKey,
}

impl Host {
    /// The same machine at another port, since one may serve its store and wait for
    /// workers.
    pub fn at_port(mut self, port: u16) -> Self {
        let machine = self.address.rsplit_once(':').map(|(machine, _)| machine);
        self.address = format!("{}:{port}", machine.unwrap_or(&self.address));
        self
    }
}

/// Someone who may connect to this machine.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Guest {
    pub key: PublicKey,
    pub roles: Vec<Role>,
    /// The names of the tasks that a worker may take. Without them it takes any that
    /// it asks for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takes: Option<Vec<String>>,
}

impl Guest {
    pub(crate) fn may_take(&self, label: &String) -> bool {
        self.takes
            .as_ref()
            .is_none_or(|takes| takes.contains(label))
    }
}

/// What a user knows of other machines, in `remote.json` of their folder of
/// vetflow. `vetflow remote` changes it.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Known {
    #[serde(default)]
    pub hosts: BTreeMap<String, Host>,
    #[serde(default)]
    pub allowed: BTreeMap<String, Guest>,
}

impl Known {
    fn file() -> Result<PathBuf, Error> {
        Ok(user_folder()?.join("remote.json"))
    }

    pub fn read() -> Result<Self, Error> {
        let file = Self::file()?;
        let fail = |why: String| Error::Remote(format!("cannot read {}: {why}", file.display()));
        match std::fs::read_to_string(&file) {
            Ok(text) => serde_json::from_str(&text).map_err(|err| fail(err.to_string())),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(err) => Err(fail(err.to_string())),
        }
    }

    /// Replaces the file whole, since a server may read it at any moment.
    pub fn write(&self) -> Result<(), Error> {
        let file = Self::file()?;
        let draft = file.with_extension(format!("{}.tmp", std::process::id()));
        std::fs::write(&draft, serde_json::to_string_pretty(self)?)
            .and_then(|()| std::fs::rename(&draft, &file))
            .map_err(|err| Error::Remote(format!("cannot write {}: {err}", file.display())))
    }

    /// The machine that `vetflow remote add` remembered under `name`.
    pub fn host(&self, name: &str) -> Result<Host, Error> {
        self.hosts.get(name).cloned().ok_or_else(|| {
            Error::Remote(format!(
                "no machine is called `{name}`, add it with `vetflow remote add`"
            ))
        })
    }

    /// Who has that key, by the name they were allowed with.
    pub fn guest(&self, key: &PublicKey) -> Option<(String, Guest)> {
        let mut all = self.allowed.iter();
        let (name, guest) = all.find(|(_, guest)| guest.key == *key)?;
        Some((name.clone(), guest.clone()))
    }

    /// Checks a name for a machine or a guest. It ends up in the history and on
    /// terminals, so it is plain.
    pub fn parse_name(text: &str) -> Result<String, String> {
        let plain = |c: char| c.is_ascii_alphanumeric() || "-_.@".contains(c);
        if text.is_empty() || text.len() > 64 || !text.chars().all(plain) {
            return Err("a name is made of letters, digits, `-`, `_`, `.` and `@`".into());
        }
        Ok(text.to_owned())
    }
}

#[derive(Serialize, Deserialize)]
struct Hello {
    versions: Vec<u32>,
    /// Who connects. The handshake proves it, since its own key comes from this one.
    key: PublicKey,
}

#[derive(Serialize, Deserialize)]
struct Welcome {
    version: u32,
}

/// A conversation between two machines, encrypted and authenticated. Each message
/// is any value that serialises to JSON.
pub struct Channel<S>(channel::Channel<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> Channel<S> {
    pub async fn send(&mut self, message: &impl Serialize) -> Result<(), ChannelError> {
        self.0.send_json(message).await
    }

    /// The next message, or `None` once the other side has closed.
    pub async fn recv<T: DeserializeOwned>(&mut self) -> Result<Option<T>, ChannelError> {
        self.0.recv_json().await
    }

    /// How long ago the last bytes arrived.
    pub(crate) fn quiet_for(&self) -> Duration {
        self.0.heard_at.elapsed()
    }
}

/// Opens a channel as `identity` to the machine whose key is `other`. The caller
/// puts a time limit on it.
pub async fn connect<S>(
    mut stream: S,
    identity: &Identity,
    other: &PublicKey,
) -> Result<Channel<S>, ChannelError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut noise = Builder::new(params())
        .prologue(PROLOGUE)?
        .local_private_key(identity.for_handshake().as_slice())?
        .remote_public_key(&other.for_handshake()?)?
        .build_initiator()?;
    let hello = serde_json::to_vec(&Hello {
        versions: VERSIONS.to_vec(),
        key: identity.public_key(),
    })?;
    let mut frame = vec![0; MAX_FRAME];
    let len = noise.write_message(&hello, &mut frame)?;
    write_frame(&mut stream, &frame[..len]).await?;

    let answer = read_frame(&mut stream).await?.ok_or_else(|| {
        refused("it closed the connection, so it does not know your key or its own is another")
    })?;
    let welcome: Welcome = serde_json::from_slice(&read_handshake(&mut noise, &answer)?)?;
    if !VERSIONS.contains(&welcome.version) {
        return Err(refused("it chose a version this vetflow does not speak"));
    }
    let noise = noise.into_transport_mode()?;
    let channel = channel::Channel::new(stream, noise, welcome.version);
    Ok(Channel(channel))
}

/// Accepts a machine for which `known` gives something, such as its name and
/// what it may do. Any other gets no answer at all. The caller puts a time limit on it.
///
/// Someone who recorded the first message of a machine can send it again and get
/// an answer, but cannot read it nor go on, so act only on what [`Channel::recv`] gives.
pub async fn accept<S, T>(
    mut stream: S,
    identity: &Identity,
    known: impl FnOnce(&PublicKey) -> Option<T>,
) -> Result<(Channel<S>, T), ChannelError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut noise = Builder::new(params())
        .prologue(PROLOGUE)?
        .local_private_key(identity.for_handshake().as_slice())?
        .build_responder()?;
    let frame = read_frame(&mut stream)
        .await?
        .ok_or_else(|| refused("it closed the connection before saying hello"))?;
    let hello: Hello = serde_json::from_slice(&read_handshake(&mut noise, &frame)?)?;
    let key = hello.key;
    if noise.get_remote_static() != Some(key.for_handshake()?.as_slice()) {
        return Err(refused("it gave the key of someone else"));
    }
    let who = known(&key).ok_or_else(|| refused(&format!("the key {key} is not known")))?;

    let version = VERSIONS
        .iter()
        .rev()
        .find(|version| hello.versions.contains(version))
        .copied()
        .ok_or_else(|| refused(&format!("it only speaks the versions {:?}", hello.versions)))?;
    let welcome = serde_json::to_vec(&Welcome { version })?;
    let mut frame = vec![0; MAX_FRAME];
    let len = noise.write_message(&welcome, &mut frame)?;
    write_frame(&mut stream, &frame[..len]).await?;
    let channel = channel::Channel::new(stream, noise.into_transport_mode()?, version);
    Ok((Channel(channel), who))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    fn only(key: PublicKey) -> impl FnOnce(&PublicKey) -> Option<&'static str> {
        move |given| (*given == key).then_some("laptop")
    }

    #[tokio::test]
    async fn two_machines_that_know_each_other_talk() {
        let (laptop, server) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (near, far) = duplex(1 << 20);
        let other = server.public_key();
        let known = only(laptop.public_key());
        let client = async {
            let mut channel = connect(near, &laptop, &other).await.unwrap();
            channel.send(&"x".repeat(200_000)).await.unwrap();
            channel.recv::<usize>().await.unwrap()
        };
        let host = async {
            let (mut channel, who) = accept(far, &server, known).await.unwrap();
            assert_eq!(who, "laptop");
            let text: String = channel.recv().await.unwrap().unwrap();
            channel.send(&text.len()).await.unwrap();
        };
        let (answer, ()) = tokio::join!(client, host);
        assert_eq!(answer, Some(200_000));
    }

    /// As when whoever waits for a message also does something else in between.
    #[tokio::test]
    async fn a_message_is_whole_however_often_its_wait_is_dropped() {
        let (laptop, server) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        // So little room that a message arrives in many pieces.
        let (near, far) = duplex(1000);
        let other = server.public_key();
        let known = only(laptop.public_key());
        let client = async {
            let mut channel = connect(near, &laptop, &other).await.unwrap();
            for n in 0..3 {
                channel.send(&vec![n; 60_000]).await.unwrap();
            }
        };
        let host = async {
            let (mut channel, _) = accept(far, &server, known).await.unwrap();
            let mut drops = 0;
            for n in 0..3 {
                let message: Vec<u8> = loop {
                    tokio::select! {
                        biased;
                        message = channel.recv() => break message.unwrap().unwrap(),
                        () = tokio::task::yield_now() => drops += 1,
                    }
                };
                assert_eq!(message, vec![n; 60_000]);
            }
            assert!(drops > 100, "{drops}");
        };
        tokio::join!(client, host);
    }

    #[tokio::test]
    async fn an_unknown_key_gets_no_answer() {
        let (stranger, server) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (near, far) = duplex(1 << 16);
        let other = server.public_key();
        let known = only(server.public_key());
        let (client, host) = tokio::join!(
            connect(near, &stranger, &other),
            accept(far, &server, known)
        );
        let why = client.err().unwrap().to_string();
        assert!(why.contains("does not know your key"), "{why}");
        let why = host.err().unwrap().to_string();
        assert!(
            why.contains(&stranger.public_key().to_string()),
            "the owner has to see whose key it was: {why}"
        );
    }

    #[tokio::test]
    async fn a_server_with_another_key_cannot_answer() {
        let (laptop, server) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let impostor = Identity::generate().unwrap();
        let (near, far) = duplex(1 << 16);
        let other = server.public_key();
        let known = only(laptop.public_key());
        let (client, host) = tokio::join!(
            connect(near, &laptop, &other),
            accept(far, &impostor, known)
        );
        assert!(client.is_err() && host.is_err());
    }

    #[tokio::test]
    async fn nobody_connects_with_the_public_key_of_someone_else() {
        let (thief, laptop) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let server = Identity::generate().unwrap();
        let (mut near, far) = duplex(1 << 16);
        let mut noise = Builder::new(params())
            .prologue(PROLOGUE)
            .unwrap()
            .local_private_key(thief.for_handshake().as_slice())
            .unwrap()
            .remote_public_key(&server.public_key().for_handshake().unwrap())
            .unwrap()
            .build_initiator()
            .unwrap();
        let hello = Hello {
            versions: VERSIONS.to_vec(),
            key: laptop.public_key(),
        };
        let mut frame = vec![0; MAX_FRAME];
        let len = noise
            .write_message(&serde_json::to_vec(&hello).unwrap(), &mut frame)
            .unwrap();
        write_frame(&mut near, &frame[..len]).await.unwrap();
        let answer = accept(far, &server, only(laptop.public_key())).await;
        let why = answer.err().unwrap().to_string();
        assert!(why.contains("the key of someone else"), "{why}");
    }

    #[test]
    fn a_signature_is_of_one_person_one_message_and_one_purpose() {
        let (ana, eva) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let key = ana.public_key();
        let signature = ana.sign("request", b"approve");
        assert!(key.signed("request", b"approve", &signature));
        assert!(!key.signed("request", b"reject", &signature));
        assert!(!key.signed("head", b"approve", &signature));
        assert!(!eva.public_key().signed("request", b"approve", &signature));
        // The same letters, with the purpose ending somewhere else.
        let shifted = ana.sign("request a", b"b");
        assert!(!key.signed("request", b"a b", &shifted));

        assert_eq!(
            signature.to_string().parse::<Signature>().unwrap(),
            signature
        );
        assert!("ab".repeat(63).parse::<Signature>().is_err());
    }

    #[test]
    fn a_weak_key_is_not_a_public_key() {
        // The neutral point, for which a signature of anything can be made up.
        let neutral = format!("01{}", "00".repeat(31));
        assert!(neutral.parse::<PublicKey>().is_err());
        assert!("ab".repeat(31).parse::<PublicKey>().is_err());
        assert!("not a key".parse::<PublicKey>().is_err());
    }

    /// A recorded hello is accepted again, since it is a good one, but nothing the
    /// sender says after it can be.
    #[tokio::test]
    async fn a_hello_sent_again_leads_nowhere() {
        let (laptop, server) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let (near, mut tap) = duplex(1 << 16);
        let other = server.public_key();
        let recorded = async {
            let hello = read_frame(&mut tap).await.unwrap().unwrap();
            drop(tap);
            hello
        };
        let (_, hello) = tokio::join!(connect(near, &laptop, &other), recorded);

        let (mut thief, far) = duplex(1 << 16);
        let known = only(laptop.public_key());
        let host = async {
            let (mut channel, _) = accept(far, &server, known).await.unwrap();
            channel.recv::<String>().await
        };
        let replay = async {
            write_frame(&mut thief, &hello).await.unwrap();
            let len = usize::from(thief.read_u16().await.unwrap());
            let mut welcome = vec![0; len];
            thief.read_exact(&mut welcome).await.unwrap();
            assert!(!String::from_utf8_lossy(&welcome).contains("version"));
            write_frame(&mut thief, &hello).await.unwrap();
            thief.shutdown().await.unwrap();
        };
        let (heard, ()) = tokio::join!(host, replay);
        assert!(heard.is_err(), "a message without the key was read");
    }

    #[test]
    fn an_identity_is_made_once_and_only_its_owner_reads_it() {
        let folder = tempfile::tempdir().unwrap();
        let file = folder.path().join("identity");
        let first = Identity::at(&file).unwrap().public_key();
        assert_eq!(Identity::at(&file).unwrap().public_key(), first);
        assert_eq!(first.to_string().parse::<PublicKey>().unwrap(), first);
        assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&file).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        std::fs::write(&file, "something else").unwrap();
        assert!(Identity::at(&file).is_err());
    }
}
