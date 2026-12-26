//! A store on hostile storage: garbage or a truncated file, a read-only
//! folder, a full disk. Each one must give a clear error and leave the file
//! as it was, never a panic or a damaged store.
#![cfg(unix)]

mod common;

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use common::TempStore;
use serde_json::{Value, json};
use vetflow_core::{Engine, Flow, RunFilter, RunState, Store, Task};

const FULL_STORE: &str = "VETFLOW_FULL_STORE";
const LEASE: Duration = Duration::from_millis(500);

fn flow() -> Flow {
    Flow::new("f")
        .task(Task::new("small", |_| async { Ok(json!(1)) }))
        .task(
            Task::new("big", |_| async {
                Ok(Value::String("x".repeat(4_000_000)))
            })
            .after(["small"]),
        )
}

fn new_folder() -> PathBuf {
    let folder = std::env::temp_dir().join(format!("vetflow-storage-{}", ulid::Ulid::generate()));
    std::fs::create_dir(&folder).unwrap();
    folder
}

fn set_mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[tokio::test]
async fn a_file_that_is_not_a_store_is_refused_and_left_alone() {
    let store = TempStore::in_file();
    let text = b"name,amount\nana,12\n".repeat(100);
    std::fs::write(&store.0, &text).unwrap();

    let err = Store::open(&store.0).err().unwrap();
    assert!(err.to_string().contains("not a database"), "{err}");
    let err = Engine::new(&store.0)
        .run(&flow(), json!({}))
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("not a database"), "{err}");
    assert_eq!(std::fs::read(&store.0).unwrap(), text);
}

#[tokio::test]
async fn a_truncated_store_gives_an_error_and_no_panic() {
    let store = TempStore::in_file();
    let small = Flow::new("f").task(Task::new("a", |_| async { Ok(json!("x".repeat(5000))) }));
    for _ in 0..30 {
        Engine::new(&store.0).run(&small, json!({})).await.unwrap();
    }
    let conn = rusqlite::Connection::open(&store.0).unwrap();
    conn.pragma_update(None, "wal_checkpoint", "TRUNCATE")
        .unwrap();
    drop(conn);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(&store.0)
        .unwrap();
    file.set_len(file.metadata().unwrap().len() / 2).unwrap();
    drop(file);

    let err = Store::open(&store.0).err().unwrap();
    assert!(err.to_string().contains("malformed"), "{err}");
    let err = Engine::new(&store.0)
        .run(&small, json!({}))
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("malformed"), "{err}");
}

#[tokio::test]
async fn a_store_in_a_read_only_folder_is_refused_and_left_alone() {
    let folder = new_folder();
    let path = folder.join("store.db");
    Engine::new(&path).run(&flow(), json!({})).await.unwrap();
    let before = std::fs::read(&path).unwrap();
    set_mode(&path, 0o444);
    set_mode(&folder, 0o555);
    // Root writes anyway, so there is nothing to test.
    if std::fs::write(folder.join("probe"), "").is_ok() {
        set_mode(&folder, 0o755);
        std::fs::remove_dir_all(&folder).unwrap();
        return;
    }

    let err = Engine::new(&path)
        .run(&flow(), json!({}))
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("readonly"), "{err}");
    let err = Engine::new(folder.join("new.db"))
        .run(&flow(), json!({}))
        .await
        .err()
        .unwrap();
    assert!(err.to_string().contains("unable to open"), "{err}");
    assert_eq!(std::fs::read(&path).unwrap(), before);

    set_mode(&folder, 0o755);
    std::fs::remove_dir_all(&folder).unwrap();
}

/// Not a test of its own: the process the full disk test starts under a file
/// size limit. It does nothing unless that test set `VETFLOW_FULL_STORE`.
#[test]
fn full_disk_child() {
    let Some(path) = std::env::var_os(FULL_STORE).map(PathBuf::from) else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let result = runtime.block_on(Engine::new(path).lease(LEASE).run(&flow(), json!({})));
    let err = result.err().unwrap();
    assert!(err.to_string().contains("I/O error"), "{err}");
}

#[test]
fn a_full_disk_stops_the_run_with_an_error_and_it_resumes_later() {
    let folder = new_folder();
    let path = folder.join("store.db");
    Store::open(&path).unwrap();

    // A file size limit of 1 MiB stands in for a full disk, since a real one
    // needs root. Ignoring SIGXFSZ turns the limit into a failed write.
    let limited = "trap '' XFSZ; ulimit -f 2048; exec \"$0\" --exact full_disk_child";
    let status = Command::new("sh")
        .args(["-c", limited])
        .arg(std::env::current_exe().unwrap())
        .env(FULL_STORE, &path)
        .status()
        .unwrap();
    assert!(status.success());

    let conn = rusqlite::Connection::open(&path).unwrap();
    let integrity: String = conn
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    let store = Store::open(&path).unwrap();
    let run_id = store.runs(1, RunFilter::default()).unwrap().remove(0).id;

    std::thread::sleep(LEASE + Duration::from_millis(200));
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let report = runtime
        .block_on(Engine::new(&path).resume(&flow(), &run_id))
        .unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    std::fs::remove_dir_all(&folder).unwrap();
}
