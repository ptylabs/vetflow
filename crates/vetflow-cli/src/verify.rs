//! `vetflow verify`: walks the hash chain of runs again and checks who signed what
//! people did in them, see `Store::verify` and `Store::check_signatures`.

use vetflow_core::{Break, Content, RunFilter, Signers, Store, Unproven};

use crate::{Result, output};

struct Checked {
    run: String,
    broken: Option<Break>,
    /// Only looked for in a history that is not broken.
    unproven: Option<Unproven>,
    /// Without the run's key the chain is checked, its outputs are not.
    outputs_checked: bool,
}

impl Checked {
    fn problem(&self) -> Option<String> {
        let broken = self.broken.map(|broken| broken.to_string());
        broken.or_else(|| self.unproven.map(|unproven| unproven.to_string()))
    }

    fn verdict(&self) -> &'static str {
        match (self.broken, self.unproven) {
            (Some(_), _) => "broken",
            (None, Some(_)) => "unproven",
            (None, None) => "intact",
        }
    }
}

/// Checks one run, or every run in the store without one, prints what each gave, and
/// fails when a history does not match its chain or a signature does not count.
pub fn verify(store: &Store, run: Option<&str>, json: bool) -> Result {
    let ids: Vec<String> = match run {
        Some(run) => vec![store.resolve_run(run)?],
        None => store
            .runs(u32::MAX, RunFilter::default())?
            .into_iter()
            .map(|r| r.id)
            .collect(),
    };
    let signers = Signers::of_user()?;
    let mut results = Vec::with_capacity(ids.len());
    for run in ids {
        let broken = store.verify(&run)?;
        let unproven = match broken {
            Some(_) => None,
            None => store.check_signatures(&run, &signers)?,
        };
        let outputs_checked = store.content(&run)? == Content::Readable;
        results.push(Checked {
            run,
            broken,
            unproven,
            outputs_checked,
        });
    }

    if json {
        let out: Vec<_> = results
            .iter()
            .map(|checked| {
                serde_json::json!({
                    "run": checked.run,
                    "intact": checked.broken.is_none(),
                    "proven": checked.problem().is_none(),
                    "outputs_checked": checked.outputs_checked,
                    "break": checked.broken,
                    "unproven": checked.unproven,
                    "problem": checked.problem(),
                })
            })
            .collect();
        println!("{}", serde_json::to_string_pretty(&out)?);
    } else {
        let rows: Vec<Vec<String>> = results
            .iter()
            .map(|checked| {
                let note = checked.problem().or_else(|| {
                    (!checked.outputs_checked)
                        .then(|| "outputs not checked, no key for them".into())
                });
                let verdict = checked.verdict().to_owned();
                vec![checked.run.clone(), verdict, note.unwrap_or_default()]
            })
            .collect();
        print!("{}", output::table(&["RUN", "HISTORY", "PROBLEM"], &rows));
    }
    let count = |wrong: fn(&Checked) -> bool| results.iter().filter(|c| wrong(c)).count();
    let broken = count(|checked| checked.broken.is_some());
    let unproven = count(|checked| checked.unproven.is_some());
    match (broken, unproven) {
        (0, 0) => Ok(()),
        (0, 1) => Err("1 run has a signature that does not count".into()),
        (0, n) => Err(format!("{n} runs have a signature that does not count").into()),
        (1, _) => Err("1 run has a history that does not match its hash chain".into()),
        (n, _) => Err(format!("{n} runs have a history that does not match its hash chain").into()),
    }
}
