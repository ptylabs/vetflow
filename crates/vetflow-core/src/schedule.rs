//! When a flow starts on its own.

use std::str::FromStr;

use croner::Cron;
use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::{Value, json};

use crate::Error;

/// What a schedule does when it comes due while the flow still has an
/// unfinished run, whether it is running, paused or left by a crash.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Overlap {
    /// Let that occurrence go and wait for the next one.
    #[default]
    Skip,
    /// Start one run as soon as the flow has no unfinished run. However many
    /// occurrences pass in the meantime, only one run starts.
    Wait,
    /// Start a run anyway, so runs of the flow may execute at the same time.
    Allow,
}

/// A repeating start time for a flow, with the parameters of its runs.
#[derive(Debug, Clone)]
pub struct Schedule {
    cron: Cron,
    tz: TimeZone,
    name: String,
    params: Value,
    overlap: Overlap,
}

impl Schedule {
    /// A cron expression read in an IANA time zone such as `Europe/Madrid`.
    /// It has five fields, or six when the first one is seconds.
    ///
    /// When the clocks change, a job with a fixed time still runs once that
    /// day, and a repeating one follows the elapsed time.
    pub fn cron(expr: &str, tz: &str) -> Result<Self, Error> {
        let invalid = |why: String| Error::InvalidSchedule(format!("`{expr}` in {tz}, {why}"));
        let schedule = Self {
            cron: Cron::from_str(expr).map_err(|e| invalid(e.to_string()))?,
            tz: TimeZone::get(tz).map_err(|e| invalid(e.to_string()))?,
            name: format!("cron {expr} {tz}"),
            params: json!({}),
            overlap: Overlap::default(),
        };
        if schedule.next_after(Timestamp::now()).is_none() {
            return Err(invalid("it never happens".into()));
        }
        Ok(schedule)
    }

    /// Parameters given to every run this schedule starts.
    pub fn params(mut self, params: Value) -> Self {
        self.params = params;
        self
    }

    /// What to do when the flow still has an unfinished run as this schedule
    /// comes due. By default the occurrence is skipped.
    pub fn on_overlap(mut self, overlap: Overlap) -> Self {
        self.overlap = overlap;
        self
    }

    /// First occurrence strictly after `t`, or `None` if there are no more.
    pub fn next_after(&self, t: Timestamp) -> Option<Timestamp> {
        let local = t.to_zoned_datetime(self.tz.clone());
        let next = self.cron.find_next_occurrence(&local, false).ok()?;
        Some(next.timestamp())
    }

    pub(crate) fn run_params(&self) -> &Value {
        &self.params
    }

    pub(crate) fn overlap(&self) -> Overlap {
        self.overlap
    }

    /// Readable form, such as `cron 0 3 * * * Europe/Madrid`.
    pub fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn next(expr: &str, tz: &str, from: &str) -> String {
        let schedule = Schedule::cron(expr, tz).unwrap();
        schedule
            .next_after(from.parse().unwrap())
            .unwrap()
            .to_string()
    }

    #[test]
    fn follows_the_time_zone_across_seasons() {
        let daily = |from| next("0 3 * * *", "Europe/Madrid", from);
        assert_eq!(daily("2026-12-11T12:00:00Z"), "2026-12-12T02:00:00Z");
        assert_eq!(daily("2026-07-01T12:00:00Z"), "2026-07-02T01:00:00Z");
    }

    #[test]
    fn never_returns_the_starting_instant() {
        assert_eq!(
            next("0 3 * * *", "UTC", "2026-12-11T03:00:00Z"),
            "2026-12-12T03:00:00Z"
        );
    }

    #[test]
    fn a_fixed_time_runs_once_when_the_clocks_change() {
        let daily = |from| next("30 2 * * *", "Europe/Madrid", from);
        // On 28 March 2027 the clock jumps from 02:00 to 03:00.
        assert_eq!(daily("2027-03-27T12:00:00Z"), "2027-03-28T01:00:00Z");
        assert_eq!(daily("2027-03-28T01:00:00Z"), "2027-03-29T00:30:00Z");
        // On 31 October 2027, 02:30 happens twice.
        assert_eq!(daily("2027-10-30T12:00:00Z"), "2027-10-31T00:30:00Z");
        assert_eq!(daily("2027-10-31T00:30:00Z"), "2027-11-01T01:30:00Z");
    }

    #[test]
    fn rejects_what_can_never_run() {
        for (expr, tz) in [
            ("every day", "UTC"),
            ("0 3 * * *", "Europe/Nowhere"),
            ("0 0 30 2 *", "UTC"),
        ] {
            let err = Schedule::cron(expr, tz).unwrap_err();
            assert!(matches!(err, Error::InvalidSchedule(_)), "{expr} {tz}");
        }
    }
}
