//! Where the store lives when the program does not say.

use std::path::{Path, PathBuf};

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

/// Whether a store is in a Postgres server, as `postgres://db.example.com/vetflow`.
pub fn is_server(store: &Path) -> bool {
    store
        .to_str()
        .is_some_and(|text| text.starts_with("postgres://") || text.starts_with("postgresql://"))
}

/// The location of a store that still means the same in another folder.
pub fn absolute_store(store: &Path) -> std::io::Result<PathBuf> {
    if is_server(store) {
        return Ok(store.to_path_buf());
    }
    std::path::absolute(store)
}

/// The location of a store as it can be shown, without the password that the one of a
/// server may have.
pub fn shown_store(store: &Path) -> String {
    let shown = store.display().to_string();
    if !is_server(store) {
        return shown;
    }
    let (address, query) = shown.split_once('?').unwrap_or((&shown, ""));
    let (scheme, rest) = address.split_once("://").unwrap_or(("", address));
    let (who, server) = rest.rsplit_once('@').unwrap_or(("", rest));
    let user = who.split(':').next().unwrap_or_default();
    let at = if user.is_empty() { "" } else { "@" };
    let options: Vec<&str> = query
        .split('&')
        .filter(|option| !option.is_empty() && !option.starts_with("password="))
        .collect();
    let mark = if options.is_empty() { "" } else { "?" };
    let options = options.join("&");
    format!("{scheme}://{user}{at}{server}{mark}{options}")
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_password_is_never_shown() {
        for (store, shown) in [
            ("runs.db", "runs.db"),
            ("postgres://localhost/db", "postgres://localhost/db"),
            ("postgres://me@localhost/db", "postgres://me@localhost/db"),
            (
                "postgres://me:pw@localhost/db?schema=a",
                "postgres://me@localhost/db?schema=a",
            ),
            (
                "postgresql://me:p@w:x@[::1]:1/db",
                "postgresql://me@[::1]:1/db",
            ),
            (
                "postgres://localhost/db?password=pw&user=me",
                "postgres://localhost/db?user=me",
            ),
        ] {
            assert_eq!(shown_store(Path::new(store)), shown);
        }
    }

    #[test]
    fn a_server_is_the_same_from_every_folder() {
        let server = Path::new("postgres://localhost/db");
        assert_eq!(absolute_store(server).unwrap(), server);
        assert!(absolute_store(Path::new("runs.db")).unwrap().is_absolute());
    }
}
