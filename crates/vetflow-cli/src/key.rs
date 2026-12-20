//! `vetflow key`: where the master key of the store is, and how to back it
//! up, restore it and replace it. The key itself is never printed.

use std::path::Path;

use vetflow_core::{KeyLocation, Store};

use crate::Result;

/// Says where the master key is kept, or that the store has none yet.
pub fn status(store: &Store, json: bool) -> Result {
    let location = store.key_location()?;
    if json {
        println!(
            "{}",
            serde_json::json!({ "location": location.as_ref().map(ToString::to_string) })
        );
    } else {
        match location {
            Some(location) => println!("the master key is in {location}"),
            None => println!("the store has no master key yet, the first run makes one"),
        }
    }
    Ok(())
}

pub fn backup(store: &Store, file: &Path, json: bool) -> Result {
    store.backup_key(file)?;
    done(
        json,
        "backup",
        &format!(
            "wrote the master key to {}, keep it somewhere safe and away from the store",
            file.display()
        ),
        None,
    )
}

pub fn restore(store: &mut Store, file: &Path, json: bool) -> Result {
    let location = store.restore_key(file)?;
    done(
        json,
        "restore",
        &format!("the master key is back in {location}"),
        Some(&location),
    )
}

pub fn rotate(store: &mut Store, json: bool) -> Result {
    let location = store.rotate_key()?;
    done(
        json,
        "rotate",
        &format!(
            "a new master key is in {location}. Backups of the old one no longer open \
             the store, make a new one with `vetflow key backup`"
        ),
        Some(&location),
    )
}

fn done(json: bool, action: &str, text: &str, location: Option<&KeyLocation>) -> Result {
    if json {
        println!(
            "{}",
            serde_json::json!({ "done": action, "location": location.map(ToString::to_string) })
        );
    } else {
        println!("{text}");
    }
    Ok(())
}
