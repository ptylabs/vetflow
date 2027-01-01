//! Wakes a running run as soon as someone writes a request for it, such as a
//! pause from the command line, instead of at the engine's next poll.
//!
//! The request itself is only ever in the store. The wake-up is one byte on a
//! Unix datagram socket that the engine running the run listens on, and it
//! carries nothing, so a lost or forged one only means the store is read at a
//! different moment. The socket lives in a folder of the user with mode 0700,
//! under a short name hashed from the store and the run, since socket paths
//! have to be short.
//!
//! Limit: Unix only, and for whoever is on the same machine and names the store in
//! the same way, when it is in a server. Otherwise a request waits for the next poll.

use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(unix)]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(unix)]
use std::time::Duration;

use tokio::sync::Notify;

#[cfg(unix)]
use crate::location::is_server;

/// Where the engine running `run_id` of the store at `store` listens.
#[cfg(unix)]
fn address(store: &Path, run_id: &str) -> Option<PathBuf> {
    // The same store reached by another relative path must give the same name.
    let store = match is_server(store) {
        true => store.to_path_buf(),
        false => std::fs::canonicalize(store).ok()?,
    };
    let mut hasher = blake3::Hasher::new();
    hasher.update(store.as_os_str().as_encoded_bytes());
    hasher.update(b"\0");
    hasher.update(run_id.as_bytes());
    let name = &hasher.finalize().to_hex()[..24];
    Some(folder()?.join(format!("{name}.sock")))
}

/// A folder that only this user can reach, for what lasts as long as a process.
#[cfg(unix)]
pub(crate) fn folder() -> Option<PathBuf> {
    use std::os::unix::fs::DirBuilderExt;

    let folder = match std::env::var_os("XDG_RUNTIME_DIR") {
        Some(runtime) if !runtime.is_empty() => PathBuf::from(runtime).join("vetflow"),
        _ => std::env::temp_dir().join(format!("vetflow-{}", rustix::process::getuid().as_raw())),
    };
    let _ = std::fs::DirBuilder::new().mode(0o700).create(&folder);
    let meta = std::fs::symlink_metadata(&folder).ok()?;
    private(&meta).then_some(folder)
}

/// None is kept where there are no Unix sockets.
#[cfg(not(unix))]
pub(crate) fn folder() -> Option<PathBuf> {
    None
}

/// Whether only this user can reach what is in the folder. One that someone
/// else made, or opened up, could hide or take the socket.
#[cfg(unix)]
fn private(meta: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    meta.is_dir()
        && meta.uid() == rustix::process::getuid().as_raw()
        && meta.permissions().mode() & 0o077 == 0
}

/// Tells the engine running `run_id`, if any, to read its requests now.
pub(crate) fn ring(store: &Path, run_id: &str) {
    #[cfg(unix)]
    if let Some(address) = address(store, run_id)
        && let Ok(socket) = std::os::unix::net::UnixDatagram::unbound()
    {
        // No engine listening is the usual case, and polling covers the rest.
        let _ = socket.set_nonblocking(true);
        let _ = socket.send_to(b"!", address);
    }
    #[cfg(not(unix))]
    let _ = (store, run_id);
}

/// The socket an engine listens on while it runs a run. A thread of its own
/// waits on it, so it works on any Tokio runtime, even one without I/O.
pub(crate) struct Doorbell {
    rung: Arc<Notify>,
    #[cfg(unix)]
    open: Arc<AtomicBool>,
    #[cfg(unix)]
    address: PathBuf,
}

impl Doorbell {
    /// `None` where there is no private folder or no Unix sockets, which
    /// leaves the run to polling.
    pub(crate) fn open(store: &Path, run_id: &str) -> Option<Self> {
        #[cfg(unix)]
        {
            let address = address(store, run_id)?;
            // Left by a process that died running this run, which this one
            // now holds.
            let _ = std::fs::remove_file(&address);
            let socket = std::os::unix::net::UnixDatagram::bind(&address).ok()?;
            // So the thread notices when the run is over.
            socket.set_read_timeout(Some(Duration::from_secs(1))).ok()?;
            let rung = Arc::new(Notify::new());
            let open = Arc::new(AtomicBool::new(true));
            let (ring, still_open) = (Arc::clone(&rung), Arc::clone(&open));
            let listen = move || {
                let mut byte = [0; 1];
                while still_open.load(Ordering::Relaxed) {
                    if socket.recv(&mut byte).is_ok() {
                        ring.notify_one();
                    }
                }
            };
            std::thread::Builder::new()
                .name("vetflow-doorbell".into())
                .spawn(listen)
                .ok()?;
            Some(Self {
                rung,
                open,
                address,
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (store, run_id);
            None
        }
    }
}

/// Returns when the doorbell rings, and never without one. A ring while
/// nobody waits is kept for the next wait.
pub(crate) async fn rung(doorbell: Option<&Doorbell>) {
    match doorbell {
        Some(doorbell) => doorbell.rung.notified().await,
        None => std::future::pending().await,
    }
}

#[cfg(unix)]
impl Drop for Doorbell {
    fn drop(&mut self) {
        self.open.store(false, Ordering::Relaxed);
        let _ = std::fs::remove_file(&self.address);
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn one_store_and_run_has_one_short_address() {
        let folder = tempfile::tempdir().unwrap();
        let store = folder.path().join("runs.db");
        std::fs::write(&store, "").unwrap();
        let again = folder.path().join(".").join("runs.db");
        let a = address(&store, "01A").unwrap();
        assert_eq!(a, address(&again, "01A").unwrap());
        assert_ne!(a, address(&store, "01B").unwrap());
        assert!(a.file_name().unwrap().len() < 30);
    }

    #[test]
    fn a_folder_others_can_open_is_not_used() {
        let folder = tempfile::tempdir().unwrap();
        let mode = |mode| {
            std::fs::set_permissions(folder.path(), std::fs::Permissions::from_mode(mode)).unwrap();
            private(&std::fs::symlink_metadata(folder.path()).unwrap())
        };
        assert!(mode(0o700));
        assert!(!mode(0o755));
        assert!(!mode(0o770));
        let file = folder.path().join("file");
        std::fs::write(&file, "").unwrap();
        assert!(!private(&std::fs::symlink_metadata(&file).unwrap()));
    }
}
