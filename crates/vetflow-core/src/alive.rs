//! Tells whether the process that holds a run has died, so that another one on the
//! same machine goes on with it at once instead of waiting for its lease to lapse.
//!
//! Each process that runs something keeps a file locked in the private folder of the
//! user, and whoever holds a run is named after that file. The system drops the lock when
//! the process ends, however that happens, so a file that can be locked belongs to a dead
//! process.
//!
//! A command that a task started may outlive its process. The next attempt would start
//! the same one next to it, so commands inherit the lock of a second file, and while one
//! of them lives the lease has to lapse, as when nothing is known.
//!
//! Limit: for processes of the same user on the same machine. The files of one that runs
//! elsewhere are not there, which says nothing of it. Neither are they on Windows, where
//! commands cannot inherit a lock. What the body of a task starts by itself is not noticed.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

use ulid::Ulid;

/// How long the files of a process stay at least. The leases it had are long over then.
const KEEP: Duration = Duration::from_secs(3600);
/// What the files of a process end in, the one it locks and the one of its commands.
const KINDS: [&str; 2] = ["alive", "commands"];

struct Process {
    name: String,
    _alive: File,
    #[cfg_attr(not(unix), expect(dead_code))]
    commands: File,
}

/// This process. `None` where there is no private folder.
static THIS: LazyLock<Option<Process>> = LazyLock::new(|| {
    let folder = crate::wake::folder()?;
    sweep(&folder);
    let name = Ulid::generate().to_string();
    let [alive, commands] = files_of(&folder, &name).map(|path| {
        let mut new = OpenOptions::new();
        let file = new.write(true).create_new(true).open(path).ok()?;
        file.try_lock().ok()?;
        Some(file)
    });
    Some(Process {
        name,
        _alive: alive?,
        commands: commands?,
    })
});

fn files_of(folder: &Path, process: &str) -> [PathBuf; 2] {
    KINDS.map(|kind| folder.join(format!("{process}.{kind}")))
}

/// A new name for whoever takes a run in this process.
pub(crate) fn owner() -> String {
    let own = Ulid::generate();
    match &*THIS {
        Some(process) => format!("{}-{own}", process.name),
        None => own.to_string(),
    }
}

/// What a command of a task inherits as descriptor 4, to be noticed if it outlives this
/// process.
#[cfg(unix)]
pub(crate) fn inherited() -> Option<command_fds::FdMapping> {
    let commands = THIS.as_ref()?.commands.try_clone().ok()?;
    Some(command_fds::FdMapping {
        parent_fd: commands.into(),
        child_fd: 4,
    })
}

/// Whether the process of `owner` and its commands have certainly ended.
pub(crate) fn has_died(owner: &str) -> bool {
    let Some((process, _)) = owner.split_once('-') else {
        return false;
    };
    // It becomes the name of a file, and it comes from the store.
    if Ulid::from_string(process).is_err() {
        return false;
    }
    crate::wake::folder().is_some_and(|folder| {
        let files = files_of(&folder, process);
        files.iter().all(|path| is_unlocked(path))
    })
}

/// Whether the file is there and nobody has it. Shared, so that several can look at once.
fn is_unlocked(path: &Path) -> bool {
    File::open(path).is_ok_and(|file| file.try_lock_shared().is_ok())
}

/// Deletes the files that dead processes left.
fn sweep(folder: &Path) {
    for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
        let path = entry.path();
        let is_old = entry
            .metadata()
            .and_then(|meta| meta.modified())
            .is_ok_and(|at| at.elapsed().is_ok_and(|age| age > KEEP));
        let kind = path.extension().and_then(|ext| ext.to_str());
        let is_ours = kind.is_some_and(|kind| KINDS.contains(&kind));
        if is_old && is_ours && is_unlocked(&path) {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn this_process_lives_and_one_nobody_knows_may_live() {
        assert!(!has_died(&owner()));
        assert!(!has_died(&format!(
            "{}-{}",
            Ulid::generate(),
            Ulid::generate()
        )));
        assert!(!has_died(&Ulid::generate().to_string()));
        assert!(!has_died("../../etc/passwd-x"));
    }

    #[test]
    fn a_process_has_died_once_both_of_its_files_are_free() {
        let process = Ulid::generate().to_string();
        let owner = format!("{process}-{}", Ulid::generate());
        let paths = files_of(&crate::wake::folder().unwrap(), &process);
        let [alive, commands] = paths.each_ref().map(|path| {
            let file = File::create(path).unwrap();
            file.lock().unwrap();
            file
        });
        assert!(!has_died(&owner));
        drop(alive);
        assert!(!has_died(&owner));
        drop(commands);
        assert!(has_died(&owner));
        for path in paths {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[test]
    fn only_old_files_of_dead_processes_are_swept() {
        let folder = tempfile::tempdir().unwrap();
        let old = std::time::SystemTime::now() - KEEP * 2;
        let make = |name: &str, is_old: bool| {
            let path = folder.path().join(name);
            let file = File::create(&path).unwrap();
            if is_old {
                file.set_modified(old).unwrap();
            }
            (path, file)
        };
        let (alive, held) = make("alive.alive", true);
        held.lock().unwrap();
        let (dead, _) = make("dead.commands", true);
        let (recent, _) = make("recent.alive", false);
        let (other, _) = make("other.sock", true);
        sweep(folder.path());
        assert!(alive.exists() && recent.exists() && other.exists());
        assert!(!dead.exists());
    }
}
