//! `vetflow verify`: walks the hash chain of runs again, see `Store::verify`.

use vetflow_core::{Content, RunFilter, Store};

use crate::{Result, output};

/// Checks one run, or every run in the store without one, prints what each
/// gave and fails when any history no longer matches its chain.
pub fn verify(store: &Store, run: Option<&str>, json: bool) -> Result {
    let ids: Vec<String> = match run {
        Some(run) => vec![store.resolve_run(run)?],
        None => store
            .runs(u32::MAX, RunFilter::default())?
            .into_iter()
            .map(|r| r.id)
            .collect(),
    };
    let mut results = Vec::with_capacity(ids.len());
    for id in ids {
        let broken = store.verify(&id)?;
        // Without the run's key the chain is checked, its outputs are not.
        let outputs_checked = store.content(&id)? == Content::Readable;
        results.push((id, broken, outputs_checked));
    }
    let broken = results.iter().filter(|(_, b, _)| b.is_some()).count();

    if json {
        let out: Vec<_> = results
            .iter()
            .map(|(id, b, outputs_checked)| {
                serde_json::json!({
                    "run": id,
                    "intact": b.is_none(),
                    "outputs_checked": outputs_checked,
                    "break": b,
                    "problem": b.map(|b| b.to_string()),
                })
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        let rows: Vec<Vec<String>> = results
            .iter()
            .map(|(id, b, outputs_checked)| match (b, outputs_checked) {
                (None, true) => vec![id.clone(), "intact".into(), String::new()],
                (None, false) => vec![
                    id.clone(),
                    "intact".into(),
                    "outputs not checked, no key for them".into(),
                ],
                (Some(b), _) => vec![id.clone(), "broken".into(), b.to_string()],
            })
            .collect();
        print!("{}", output::table(&["RUN", "HISTORY", "PROBLEM"], &rows));
    }
    match broken {
        0 => Ok(()),
        1 => Err("1 run has a history that does not match its hash chain".into()),
        n => Err(format!("{n} runs have a history that does not match its hash chain").into()),
    }
}
