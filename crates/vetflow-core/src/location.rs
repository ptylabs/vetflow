//! Where the store lives when the program does not say.
//!
//! Every program on a machine uses the same store by default, so `vetflow
//! runs` lists the runs of every project from any folder, and no repository
//! has to hold a database file.

use std::path::PathBuf;

use crate::{Error, STORE_FORMAT};

/// The store to use when none is given. It is `VETFLOW_STORE` when that is
/// set, and otherwise a file in the per-user data folder of the system whose
/// name carries the store format, so that a vetflow with another format
/// keeps its own file next to this one.
///
/// | System | Store |
/// | --- | --- |
/// | Linux and other Unix | `$XDG_DATA_HOME/vetflow/store-v1.db`, or `~/.local/share/vetflow/store-v1.db` |
/// | macOS | `~/Library/Application Support/vetflow/store-v1.db` |
/// | Windows | `%LOCALAPPDATA%\vetflow\store-v1.db` |
///
/// The `vetflow` folder is created if it is missing, readable only by the
/// user on Unix. The store file itself is created when it is first opened.
pub fn default_store() -> Result<PathBuf, Error> {
    if let Some(path) = std::env::var_os("VETFLOW_STORE").filter(|p| !p.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    let folder = data_folder()?.join("vetflow");
    create_private_folder(&folder).map_err(|err| {
        Error::StoreLocation(format!("cannot create {}: {err}", folder.display()))
    })?;
    Ok(folder.join(store_file_name(STORE_FORMAT)))
}

/// Default stores of earlier formats still in the data folder, oldest first.
/// They belong to an older vetflow and this one does not read them, so the
/// CLI mentions them instead of letting their runs look lost. Empty when
/// `VETFLOW_STORE` is set, since then the default folder is not in use.
pub fn older_default_stores() -> Result<Vec<PathBuf>, Error> {
    if std::env::var_os("VETFLOW_STORE").is_some_and(|p| !p.is_empty()) {
        return Ok(Vec::new());
    }
    let folder = data_folder()?.join("vetflow");
    Ok((0..STORE_FORMAT)
        .map(|format| folder.join(store_file_name(format)))
        .filter(|path| path.is_file())
        .collect())
}

/// `store-v1.db` for format 1.
fn store_file_name(format: u32) -> String {
    format!("store-v{format}.db")
}

/// The folder where the system keeps data of each user's programs.
fn data_folder() -> Result<PathBuf, Error> {
    let from_env = |name: &str| {
        std::env::var_os(name)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
    };
    let missing = |name: &str| {
        Error::StoreLocation(format!(
            "{name} is not set, so there is no default store. Set VETFLOW_STORE or pass a store"
        ))
    };
    if cfg!(windows) {
        from_env("LOCALAPPDATA").ok_or_else(|| missing("LOCALAPPDATA"))
    } else if cfg!(target_os = "macos") {
        let home = from_env("HOME").ok_or_else(|| missing("HOME"))?;
        Ok(home.join("Library").join("Application Support"))
    } else if let Some(xdg) = from_env("XDG_DATA_HOME") {
        Ok(xdg)
    } else {
        let home = from_env("HOME").ok_or_else(|| missing("HOME"))?;
        Ok(home.join(".local").join("share"))
    }
}

#[cfg(unix)]
fn create_private_folder(folder: &std::path::Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(folder)
}

#[cfg(not(unix))]
fn create_private_folder(folder: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(folder)
}
