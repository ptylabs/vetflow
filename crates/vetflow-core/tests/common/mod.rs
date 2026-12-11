//! Helpers shared by the integration tests.

use std::path::PathBuf;

/// A fresh store path in the system temp directory, removed on drop.
pub struct TempStore(pub PathBuf);

impl TempStore {
    pub fn new() -> Self {
        Self(std::env::temp_dir().join(format!("vetflow-test-{}.db", ulid::Ulid::generate())))
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}
