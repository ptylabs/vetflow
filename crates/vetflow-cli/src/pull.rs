//! `vetflow pull`, `pack` and `unpack`: a finished run taken from the machine where it
//! ran to another one, over the network or in a file.

use std::fs::File;
use std::io::{BufReader, BufWriter, Write};
use std::path::Path;

use vetflow_core::remote::{Identity, Known, PublicKey};
use vetflow_core::{Pulled, Signers, Store};

use crate::{Result, remote};

/// Brings a run from the machine called `host` to the store at `path`.
pub fn pull(path: &Path, host: &str, run: &str, json: bool) -> Result {
    let own = Identity::of_user()?.public_key();
    let machine = Known::read()?.host(host)?;
    let packed = remote::fetch(host, &machine, run, &own)?;
    // It was added as the key of that machine, so what it signed counts here.
    Signers::remember(machine.key, Some(host))?;
    let from_there = Signers::default().with(machine.key, None);
    let run_id = Store::open(path)?.unpack(packed.as_bytes(), &from_there)?;
    arrived(&run_id, json)
}

/// Writes a run for the owner of a key on stdout.
pub fn pack(store: &Store, run: &str, to: &str) -> Result {
    let run_id = store.resolve_run(run)?;
    let key = match to.parse::<PublicKey>() {
        Ok(key) => key,
        Err(_) => {
            let known = Known::read()?;
            let guest = known.allowed.get(to).ok_or_else(|| {
                format!("{to} is neither a key nor a name of `vetflow remote allow`")
            })?;
            guest.key
        }
    };
    let mut out = BufWriter::new(std::io::stdout().lock());
    store.pack(&run_id, &key, &crate::control::actor(), &mut out)?;
    Ok(out.flush()?)
}

/// Takes a run from a file that `pack` wrote.
pub fn unpack(path: &Path, file: &Path, json: bool) -> Result {
    let packed = File::open(file).map_err(|err| format!("{}: {err}", file.display()))?;
    let run_id = Store::open(path)?.unpack(BufReader::new(packed), &Signers::of_user()?)?;
    arrived(&run_id, json)
}

fn arrived(run_id: &str, json: bool) -> Result {
    if json {
        println!("{}", serde_json::json!({ "run": run_id }));
    } else {
        println!(
            "run {run_id} is here. `vetflow show {run_id}` reads it and `vetflow replay {run_id}` runs it again"
        );
    }
    Ok(())
}

/// The name of the machine that a run was pulled from, or its key when it has none.
pub fn origin(pulled: &Pulled, known: &Known) -> String {
    let mut hosts = known.hosts.iter();
    let host = hosts.find(|(_, host)| host.key == pulled.from);
    host.map_or_else(|| pulled.from.to_string(), |(name, _)| name.clone())
}
