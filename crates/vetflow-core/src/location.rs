//! Where the store lives when the program does not say.

use std::path::PathBuf;

use crate::{Error, STORE_FORMAT};

/// `VETFLOW_STORE`, or else `store-v<format>.db` in the user's data folder,
/// which is created readable only by the user on Unix.
pub fn default_store() -> Result<PathBuf, Error> {
    if let Some(path) = std::env::var_os("VETFLOW_STORE").filter(|p| !p.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    Ok(user_folder()?.join(store_file_name(STORE_FORMAT)))
}

/// The folder where vetflow keeps what is of the user and not of a project,
/// created readable only by them on Unix.
pub fn user_folder() -> Result<PathBuf, Error> {
    let folder = data_folder()?.join("vetflow");
    create_private_folder(&folder).map_err(|err| {
        Error::StoreLocation(format!("cannot create {}: {err}", folder.display()))
    })?;
    Ok(folder)
}

/// Default stores of earlier formats in the data folder, oldest first.
/// Empty when `VETFLOW_STORE` is set.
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

fn store_file_name(format: u32) -> String {
    format!("store-v{format}.db")
}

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
