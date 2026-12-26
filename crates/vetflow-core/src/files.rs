//! The files that a schedule made with [`Schedule::on_change`](crate::Schedule::on_change)
//! watches.

use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant, UNIX_EPOCH};

use crate::sql::{Connection, params};

use crate::{Error, Store};

/// What a schedule watches.
#[derive(Debug, Clone)]
pub(crate) struct Watched {
    /// A path with `*`, `?`, `[...]` or `**`.
    pub pattern: String,
    /// How long a file has to stay the same before a run gets it.
    pub settle: Duration,
}

/// A file as it is now. The mark is a keyed hash of its path, size and time of
/// change, so another one means that it changed, and the store holds no names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct File {
    pub path: String,
    pub mark: String,
}

/// The files that settled, for a run.
#[derive(Debug, Default)]
pub(crate) struct Settled {
    pub paths: Vec<String>,
    pub marks: Vec<String>,
}

/// What a daemon remembers of the files of a schedule between two looks.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    last: Vec<File>,
    /// The files that no run has got, by mark, since when each one is like that.
    settling: BTreeMap<String, (String, Instant)>,
}

impl Watch {
    /// Whether nothing happened since the last look, and nothing was left then.
    pub fn is_quiet(&self, now: &[File]) -> bool {
        self.settling.is_empty() && self.last == now
    }

    /// The files of `now` that a run can get, given the marks of those that some
    /// run has got. It waits until all of them settle, so that files that arrive
    /// together go in one run, but not forever when they never stop arriving.
    pub fn look(
        &mut self,
        now: Vec<File>,
        got: &HashSet<String>,
        settle: Duration,
        at: Instant,
    ) -> Option<Settled> {
        let new = now.iter().filter(|file| !got.contains(&file.mark));
        let mut settling = BTreeMap::new();
        for File { path, mark } in new {
            let since = self.settling.get(mark).map_or(at, |(_, since)| *since);
            settling.insert(mark.clone(), (path.clone(), since));
        }
        self.settling = settling;
        self.last = now;

        let waited = |since: &Instant| at.duration_since(*since);
        let since = || self.settling.values().map(|(_, since)| since);
        let all = since().all(|since| waited(since) >= settle);
        let too_long = since().any(|since| waited(since) >= settle * 10);
        if !all && !too_long {
            return None;
        }
        let mut settled: Vec<(&String, &String)> = self
            .settling
            .iter()
            .filter(|(_, (_, since))| waited(since) >= settle)
            .map(|(mark, (path, _))| (path, mark))
            .collect();
        settled.sort();
        let (paths, marks) = settled
            .into_iter()
            .map(|(path, mark)| (path.clone(), mark.clone()))
            .unzip();
        Some(Settled { paths, marks }).filter(|settled| !settled.marks.is_empty())
    }
}

impl Store {
    /// The files that match a pattern, by their absolute path.
    /// Limit: it looks at every one of them each time, which is slow for hundreds
    /// of thousands or in a remote folder. Asking the operating system to tell
    /// about changes would help then.
    pub(crate) fn files(&self, pattern: &str) -> Result<Vec<File>, Error> {
        // The key that the hash needs exists from the first time it is asked for.
        self.master()?;
        let key = self.id_key()?.as_bytes();
        let invalid =
            |why: String| Error::InvalidSchedule(format!("when `{pattern}` changes, {why}"));
        let absolute = std::path::absolute(pattern).map_err(|err| invalid(err.to_string()))?;
        let found =
            glob::glob(&absolute.to_string_lossy()).map_err(|err| invalid(err.to_string()))?;
        let mut files = Vec::new();
        // One that cannot be read now, or that is gone already, may be there later.
        for path in found.flatten() {
            let Ok(about) = path.metadata() else { continue };
            if !about.is_file() {
                continue;
            }
            let changed = about.modified().ok();
            let changed = changed.and_then(|at| at.duration_since(UNIX_EPOCH).ok());
            let path = path.to_string_lossy().into_owned();
            let state = serde_json::json!([
                path,
                about.len(),
                changed.map(|at| at.as_nanos().to_string())
            ]);
            let mark = blake3::keyed_hash(key, state.to_string().as_bytes());
            files.push(File {
                path,
                mark: mark.to_hex().to_string(),
            });
        }
        Ok(files)
    }

    /// The marks of the files that the runs of a trigger have got.
    pub(crate) fn seen_files(&self, trigger: [&str; 3]) -> Result<HashSet<String>, Error> {
        let mut stmt = self.conn.prepare(
            "SELECT mark FROM seen_files WHERE project = ?1 AND flow = ?2 AND trigger = ?3",
        )?;
        let marks = stmt.query_map(trigger, |r| r.get(0))?;
        Ok(marks.collect::<Result<_, _>>()?)
    }
}

/// Notes that the trigger is done with these files. False when it was already with
/// all of them.
pub(crate) fn note_seen(
    conn: &Connection,
    [project, flow, trigger]: [&str; 3],
    marks: &[String],
) -> Result<bool, Error> {
    let mut insert = conn.prepare(
        "INSERT INTO seen_files (project, flow, trigger, mark) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT DO NOTHING",
    )?;
    let mut any = false;
    for mark in marks {
        any |= insert.execute(params![project, flow, trigger, mark])? > 0;
    }
    Ok(any)
}

/// Forgets the files that are no longer like that, all but those in `present`.
pub(crate) fn forget_others(
    conn: &Connection,
    [project, flow, trigger]: [&str; 3],
    present: &[String],
) -> Result<(), Error> {
    conn.execute(
        "DELETE FROM seen_files WHERE project = ?1 AND flow = ?2 AND trigger = ?3
         AND mark NOT IN (SELECT value FROM json_each(?4))",
        params![project, flow, trigger, serde_json::to_string(present)?],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const SETTLE: Duration = Duration::from_secs(2);

    /// Files named by one letter, whose mark is the letter and its version.
    fn files(marks: &[&str]) -> Vec<File> {
        let file = |mark: &&str| File {
            path: mark[..1].into(),
            mark: (*mark).into(),
        };
        marks.iter().map(file).collect()
    }

    #[test]
    fn files_that_arrive_together_wait_for_the_last_one_to_settle() {
        let (mut watch, start) = (Watch::default(), Instant::now());
        let got = HashSet::from(["a1".to_owned()]);
        let mut look = |marks: &[&str], secs: u64| {
            let at = start + Duration::from_secs(secs);
            watch
                .look(files(marks), &got, SETTLE, at)
                .map(|it| it.paths)
        };
        assert_eq!(look(&["a1"], 0), None);
        assert_eq!(look(&["a1", "b1"], 1), None);
        // It is still being written, and another one arrives.
        assert_eq!(look(&["a1", "b2", "c1"], 3), None);
        assert_eq!(look(&["a1", "b2", "c1"], 4), None);
        let both = Some(vec!["b".to_owned(), "c".to_owned()]);
        assert_eq!(look(&["a1", "b2", "c1"], 5), both);
        // Nobody took them, so they are still there to take.
        assert_eq!(look(&["a1", "b2", "c1"], 6), both);
        // One that goes away no longer counts.
        assert_eq!(look(&["a1", "c1"], 7), Some(vec!["c".to_owned()]));
    }

    #[test]
    fn files_that_never_stop_arriving_do_not_wait_forever() {
        let (mut watch, start) = (Watch::default(), Instant::now());
        let mut marks: Vec<String> = Vec::new();
        for secs in 0..=20 {
            marks.push(format!("{}1", char::from(b'a' + secs)));
            let marks: Vec<&str> = marks.iter().map(String::as_str).collect();
            let at = start + Duration::from_secs(secs.into());
            let settled = watch.look(files(&marks), &HashSet::new(), SETTLE, at);
            if secs < 20 {
                assert!(settled.is_none(), "after {secs} seconds");
            } else {
                // All but the last two, which are still settling.
                assert_eq!(settled.unwrap().paths.len(), 19);
            }
        }
    }
}
