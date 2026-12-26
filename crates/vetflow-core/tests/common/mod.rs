use std::path::PathBuf;

/// Where the tests keep their stores when it is set, such as
/// `postgres://postgres@localhost/postgres`, instead of in files.
const SERVER: &str = "VETFLOW_TEST_POSTGRES";

/// Where a store with this name is kept, or would be created.
pub fn location(name: &str) -> PathBuf {
    match std::env::var(SERVER) {
        Ok(server) => format!("{server}?schema=test_{}", name.to_lowercase()).into(),
        Err(_) => std::env::temp_dir().join(format!("vetflow-test-{name}.db")),
    }
}

/// A fresh store. Its files are removed on drop, and a server for tests is thrown away
/// whole.
pub struct TempStore(pub PathBuf);

#[allow(dead_code, reason = "each file of tests uses what it needs")]
impl TempStore {
    pub fn new() -> Self {
        Self(location(&ulid::Ulid::generate().to_string()))
    }

    /// Always a file, for a test that opens it with something else than vetflow.
    pub fn in_file() -> Self {
        let name = ulid::Ulid::generate();
        Self(std::env::temp_dir().join(format!("vetflow-test-{name}.db")))
    }
}

impl Drop for TempStore {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm", ".key"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}
