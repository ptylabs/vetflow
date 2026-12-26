//! Keys for encryption at rest, as `docs/security.md` (3. Encryption at rest)
//! describes.
//!
//! A master key, kept outside the store, seals every other key. Each store
//! has an id and a blob-id key, and each run a data key, all stored sealed in
//! the store. Sealing is XChaCha20-Poly1305 with a random nonce, and the
//! context a key belongs to (the store, or the run's id) is bound to it, so a
//! sealed key cannot be moved to another run.
//!
//! The master key lives in the OS keyring, or in a `<store>.key` file next to
//! the store, readable only by its owner, where there is no keyring or
//! `VETFLOW_KEYRING` is `off`. For a store in a server that file is in the folder of
//! the user, with the id of the store in its name. A file next to the store always wins, so a
//! store copied together with its key keeps working.

use std::fmt;
use std::io::Write;
use std::path::{Path, PathBuf};

use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
use zeroize::Zeroizing;

use crate::Error;
use crate::location::{is_server, user_folder};

const KEY_LEN: usize = 32;
const NONCE_LEN: usize = 24;
/// The keyring service every vetflow master key is filed under.
const KEYRING_SERVICE: &str = "vetflow";
/// First line of a key file, so a stray file is never taken for a key.
const FILE_HEADER: &str = "vetflow master key 1";

/// 32 random bytes, wiped from memory when dropped.
#[derive(Clone)]
pub(crate) struct Key(Zeroizing<[u8; KEY_LEN]>);

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Key([redacted])")
    }
}

impl Key {
    pub(crate) fn random() -> Result<Self, Error> {
        let mut bytes = Zeroizing::new([0u8; KEY_LEN]);
        getrandom::fill(bytes.as_mut_slice())
            .map_err(|e| Error::Key(format!("no randomness for a new key: {e}")))?;
        Ok(Self(bytes))
    }

    pub(crate) fn from_slice(bytes: &[u8]) -> Result<Self, Error> {
        let bytes: [u8; KEY_LEN] = bytes
            .try_into()
            .map_err(|_| Error::Key(format!("a key has {} bytes, not {KEY_LEN}", bytes.len())))?;
        Ok(Self(Zeroizing::new(bytes)))
    }

    pub(crate) fn as_bytes(&self) -> &[u8; KEY_LEN] {
        &self.0
    }

    /// Encrypts `plain` for `context`, as the nonce followed by the
    /// ciphertext. Opening it needs the same key and context.
    pub(crate) fn seal(&self, plain: &[u8], context: &[u8]) -> Result<Vec<u8>, Error> {
        let mut nonce = [0u8; NONCE_LEN];
        getrandom::fill(&mut nonce)
            .map_err(|e| Error::Key(format!("no randomness for a nonce: {e}")))?;
        let cipher = XChaCha20Poly1305::new(&(*self.0).into());
        let sealed = cipher
            .encrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: plain,
                    aad: context,
                },
            )
            .map_err(|_| Error::Key("encryption failed".into()))?;
        let mut out = Vec::with_capacity(NONCE_LEN + sealed.len());
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&sealed);
        Ok(out)
    }

    /// Decrypts what [`Key::seal`] gave for `context`. Fails with
    /// [`Error::Decrypt`] for another key or context, or a changed byte.
    pub(crate) fn open(&self, sealed: &[u8], context: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
        let (nonce, ciphertext) = sealed.split_at_checked(NONCE_LEN).ok_or(Error::Decrypt)?;
        let nonce: [u8; NONCE_LEN] = nonce.try_into().map_err(|_| Error::Decrypt)?;
        let cipher = XChaCha20Poly1305::new(&(*self.0).into());
        cipher
            .decrypt(
                &XNonce::from(nonce),
                Payload {
                    msg: ciphertext,
                    aad: context,
                },
            )
            .map(Zeroizing::new)
            .map_err(|_| Error::Decrypt)
    }

    fn to_hex(&self) -> Zeroizing<String> {
        let mut hex = Zeroizing::new(String::with_capacity(KEY_LEN * 2));
        for byte in self.0.iter() {
            hex.push_str(&format!("{byte:02x}"));
        }
        hex
    }

    fn from_hex(hex: &str) -> Result<Self, Error> {
        let hex = hex.trim();
        if hex.len() != KEY_LEN * 2 || !hex.is_ascii() {
            return Err(Error::Key("a key is 64 hexadecimal digits".into()));
        }
        let mut bytes = Zeroizing::new([0u8; KEY_LEN]);
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
                .map_err(|_| Error::Key("a key is 64 hexadecimal digits".into()))?;
        }
        Ok(Self(bytes))
    }
}

/// The context a store's blob-id key is sealed for.
pub(crate) const STORE_CONTEXT: &[u8] = b"vetflow store";

/// The context a run's data key is sealed for.
pub(crate) fn run_context(run_id: &str) -> Vec<u8> {
    format!("vetflow run {run_id}").into_bytes()
}

/// Where a store's master key is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum KeyLocation {
    /// The OS keyring, under service `vetflow` and this account.
    Keyring(String),
    /// A file readable only by its owner.
    File(PathBuf),
    /// Memory only, for a store that is not a file.
    Memory,
}

impl fmt::Display for KeyLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Keyring(account) => write!(
                f,
                "the OS keyring, service `{KEYRING_SERVICE}`, account `{account}`"
            ),
            Self::File(path) => write!(f, "the file {}", path.display()),
            Self::Memory => f.write_str("memory, since the store is not a file"),
        }
    }
}

/// Where the master key of the store at `store` (`None` in memory) with id
/// `store_id` is, or would be created.
pub(crate) fn location(store: Option<&Path>, store_id: &str) -> Result<KeyLocation, Error> {
    let Some(store) = store else {
        return Ok(KeyLocation::Memory);
    };
    let file = key_file(store, store_id)?;
    if file.exists() || !keyring_works() {
        return Ok(KeyLocation::File(file));
    }
    Ok(KeyLocation::Keyring(format!("store {store_id}")))
}

/// The file where the key goes when the keyring is not there or refuses it.
pub(crate) fn file_location(store: &Path, store_id: &str) -> Result<KeyLocation, Error> {
    key_file(store, store_id).map(KeyLocation::File)
}

/// Next to a store that is a file, and in the folder of the user for one in a server.
fn key_file(store: &Path, store_id: &str) -> Result<PathBuf, Error> {
    if is_server(store) {
        return Ok(user_folder()?.join(format!("store-{store_id}.key")));
    }
    let mut name = store.file_name().unwrap_or_default().to_os_string();
    name.push(".key");
    Ok(store.with_file_name(name))
}

/// The file a key waits in while it replaces another, see [`rotate`].
fn next_of(location: &KeyLocation) -> KeyLocation {
    match location {
        KeyLocation::Keyring(account) => KeyLocation::Keyring(format!("{account} next")),
        KeyLocation::File(path) => {
            let mut name = path.file_name().unwrap_or_default().to_os_string();
            name.push(".next");
            KeyLocation::File(path.with_file_name(name))
        }
        KeyLocation::Memory => KeyLocation::Memory,
    }
}

/// Whether the OS keyring can be used here.
fn keyring_works() -> bool {
    if std::env::var("VETFLOW_KEYRING").is_ok_and(|v| v == "off") {
        return false;
    }
    keyring_available()
}

#[cfg(feature = "keyring")]
fn keyring_available() -> bool {
    keyring::Entry::store_status().is_ok()
}

#[cfg(not(feature = "keyring"))]
fn keyring_available() -> bool {
    false
}

/// Reads the key kept at `location`, `None` when there is none.
pub(crate) fn read(location: &KeyLocation, store_id: &str) -> Result<Option<Key>, Error> {
    match location {
        KeyLocation::Keyring(account) => read_keyring(account),
        KeyLocation::File(path) => read_file(path, store_id),
        KeyLocation::Memory => Ok(None),
    }
}

/// Keeps `key` at `location`, replacing what was there.
pub(crate) fn write(location: &KeyLocation, store_id: &str, key: &Key) -> Result<(), Error> {
    match location {
        KeyLocation::Keyring(account) => write_keyring(account, key),
        KeyLocation::File(path) => write_file(path, store_id, key, true),
        KeyLocation::Memory => Ok(()),
    }
}

/// Removes the key at `location`, if any.
pub(crate) fn remove(location: &KeyLocation) -> Result<(), Error> {
    match location {
        KeyLocation::Keyring(account) => remove_keyring(account),
        KeyLocation::File(path) => match std::fs::remove_file(path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                Err(Error::Key(format!("cannot remove {}: {e}", path.display())))
            }
            _ => Ok(()),
        },
        KeyLocation::Memory => Ok(()),
    }
}

/// The key that may be waiting at the "next" place of `location`, left by
/// a rotation that stopped halfway.
pub(crate) fn read_next(location: &KeyLocation, store_id: &str) -> Result<Option<Key>, Error> {
    read(&next_of(location), store_id)
}

pub(crate) fn write_next(location: &KeyLocation, store_id: &str, key: &Key) -> Result<(), Error> {
    write(&next_of(location), store_id, key)
}

pub(crate) fn remove_next(location: &KeyLocation) -> Result<(), Error> {
    remove(&next_of(location))
}

#[cfg(feature = "keyring")]
fn entry(account: &str) -> Result<keyring::Entry, Error> {
    keyring::Entry::new(KEYRING_SERVICE, account)
        .map_err(|e| Error::Key(format!("the OS keyring: {e}")))
}

#[cfg(feature = "keyring")]
fn read_keyring(account: &str) -> Result<Option<Key>, Error> {
    match entry(account)?.get_secret() {
        Ok(secret) => Key::from_slice(&Zeroizing::new(secret)).map(Some),
        Err(keyring::Error::NoEntry) => Ok(None),
        Err(e) => Err(Error::Key(format!("the OS keyring: {e}"))),
    }
}

#[cfg(feature = "keyring")]
fn write_keyring(account: &str, key: &Key) -> Result<(), Error> {
    entry(account)?
        .set_secret(key.as_bytes())
        .map_err(|e| Error::Key(format!("the OS keyring: {e}")))
}

#[cfg(feature = "keyring")]
fn remove_keyring(account: &str) -> Result<(), Error> {
    match entry(account)?.delete_credential() {
        Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
        Err(e) => Err(Error::Key(format!("the OS keyring: {e}"))),
    }
}

#[cfg(not(feature = "keyring"))]
fn read_keyring(_: &str) -> Result<Option<Key>, Error> {
    Err(no_keyring())
}

#[cfg(not(feature = "keyring"))]
fn write_keyring(_: &str, _: &Key) -> Result<(), Error> {
    Err(no_keyring())
}

#[cfg(not(feature = "keyring"))]
fn remove_keyring(_: &str) -> Result<(), Error> {
    Err(no_keyring())
}

#[cfg(not(feature = "keyring"))]
fn no_keyring() -> Error {
    Error::Key("this vetflow was built without the `keyring` feature".into())
}

/// Reads a key file: the header, the store id and the key in hexadecimal.
pub(crate) fn read_file(path: &Path, store_id: &str) -> Result<Option<Key>, Error> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => Zeroizing::new(text),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::Key(format!("cannot read {}: {e}", path.display()))),
    };
    warn_if_readable_by_others(path);
    let mut lines = text.lines();
    if lines.next() != Some(FILE_HEADER) {
        return Err(Error::Key(format!(
            "{} is not a vetflow key file",
            path.display()
        )));
    }
    let id = lines.next().and_then(|l| l.strip_prefix("store "));
    if id != Some(store_id) {
        return Err(Error::Key(format!(
            "{} holds the key of another store",
            path.display()
        )));
    }
    let hex = lines
        .next()
        .ok_or_else(|| Error::Key(format!("{} has no key", path.display())))?;
    Key::from_hex(hex).map(Some)
}

/// Writes a key file readable only by its owner. Without `replace` an
/// existing file is an error, so a backup never overwrites another one.
pub(crate) fn write_file(
    path: &Path,
    store_id: &str,
    key: &Key,
    replace: bool,
) -> Result<(), Error> {
    let fail = |e: std::io::Error| Error::Key(format!("cannot write {}: {e}", path.display()));
    let text = Zeroizing::new(format!(
        "{FILE_HEADER}\nstore {store_id}\n{}\n",
        key.to_hex().as_str()
    ));
    // Written whole to a new file and moved into place, so a crash never
    // leaves half a key behind.
    let mut temp = path.as_os_str().to_os_string();
    temp.push(".tmp");
    let temp = PathBuf::from(temp);
    let _ = std::fs::remove_file(&temp);
    let mut file = new_private_file(&temp).map_err(fail)?;
    file.write_all(text.as_bytes()).map_err(fail)?;
    file.sync_all().map_err(fail)?;
    drop(file);
    if !replace && path.exists() {
        let _ = std::fs::remove_file(&temp);
        return Err(Error::Key(format!(
            "{} already exists, choose another file",
            path.display()
        )));
    }
    std::fs::rename(&temp, path).map_err(fail)
}

#[cfg(unix)]
pub(crate) fn new_private_file(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

#[cfg(not(unix))]
pub(crate) fn new_private_file(path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
}

#[cfg(unix)]
fn warn_if_readable_by_others(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(meta) = std::fs::metadata(path)
        && meta.permissions().mode() & 0o077 != 0
    {
        tracing::warn!(
            "{} can be read by other users, restrict it with `chmod 600`",
            path.display()
        );
    }
}

#[cfg(not(unix))]
fn warn_if_readable_by_others(_: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sealed_value_opens_only_with_its_key_and_context() {
        let key = Key::random().unwrap();
        let sealed = key.seal(b"secret", b"run a").unwrap();
        assert_eq!(key.open(&sealed, b"run a").unwrap().as_slice(), b"secret");
        assert!(matches!(key.open(&sealed, b"run b"), Err(Error::Decrypt)));
        let other = Key::random().unwrap();
        assert!(matches!(other.open(&sealed, b"run a"), Err(Error::Decrypt)));
        let mut changed = sealed.clone();
        *changed.last_mut().unwrap() ^= 1;
        assert!(matches!(key.open(&changed, b"run a"), Err(Error::Decrypt)));
        assert!(matches!(
            key.open(&sealed[..10], b"run a"),
            Err(Error::Decrypt)
        ));
    }

    #[test]
    fn sealing_twice_gives_different_bytes() {
        let key = Key::random().unwrap();
        assert_ne!(key.seal(b"x", b"").unwrap(), key.seal(b"x", b"").unwrap());
    }

    #[test]
    fn a_key_survives_hexadecimal_and_rejects_anything_else() {
        let key = Key::random().unwrap();
        let back = Key::from_hex(&key.to_hex()).unwrap();
        assert_eq!(back.as_bytes(), key.as_bytes());
        assert!(Key::from_hex("abc").is_err());
        assert!(Key::from_hex(&"zz".repeat(32)).is_err());
        assert!(!format!("{key:?}").contains(&key.to_hex()[..8]));
    }

    #[test]
    fn a_key_file_is_private_and_names_its_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db.key");
        let key = Key::random().unwrap();
        write_file(&path, "s1", &key, false).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let read = read_file(&path, "s1").unwrap().unwrap();
        assert_eq!(read.as_bytes(), key.as_bytes());
        assert!(read_file(&path, "s2").is_err(), "another store's key");
        assert!(
            write_file(&path, "s1", &key, false).is_err(),
            "no overwrite"
        );
        assert!(read_file(&dir.path().join("none"), "s1").unwrap().is_none());
        std::fs::write(&path, "hello").unwrap();
        assert!(read_file(&path, "s1").is_err());
    }
}
