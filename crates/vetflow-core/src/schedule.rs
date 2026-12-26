//! When a flow starts on its own.

use std::str::FromStr;

use croner::Cron;
use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde_json::{Value, json};

use crate::{Error, Interval};

/// What a due schedule does while the flow still has an unfinished run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Overlap {
    /// Let that occurrence go.
    #[default]
    Skip,
    /// Start one run once the flow has no unfinished run, however many occurrences passed.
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
    interval: bool,
}

impl Schedule {
    /// A cron expression of five fields, or six with seconds first, in an IANA
    /// time zone such as `Europe/Madrid`. On clock changes a fixed-time job still
    /// runs once that day.
    pub fn cron(expr: &str, tz: &str) -> Result<Self, Error> {
        let invalid = |why: String| Error::InvalidSchedule(format!("`{expr}` in {tz}, {why}"));
        let schedule = Self {
            cron: Cron::from_str(expr).map_err(|e| invalid(e.to_string()))?,
            tz: TimeZone::get(tz).map_err(|e| invalid(e.to_string()))?,
            name: format!("cron {expr} {tz}"),
            params: json!({}),
            overlap: Overlap::default(),
            interval: false,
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

    /// What to do when the flow still has an unfinished run as this comes due.
    /// Skips by default.
    pub fn on_overlap(mut self, overlap: Overlap) -> Self {
        self.overlap = overlap;
        self
    }

    /// Gives each run the params `interval_start` and `interval_end`, which are the
    /// occurrence before the one that starts it and that one. They have the form
    /// of a [`Backfill`](crate::Backfill), so the runs of a schedule at midnight
    /// count as the days of a backfill in the same time zone.
    pub fn interval(mut self) -> Self {
        self.interval = true;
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

    /// The params of the run that the occurrence at `due` starts.
    pub(crate) fn run_params_at(&self, due: Timestamp) -> Value {
        let (true, Value::Object(params)) = (self.interval, &self.params) else {
            return self.params.clone();
        };
        let end = due.to_zoned_datetime(self.tz.clone());
        match self.cron.find_previous_occurrence(&end, false) {
            Ok(start) => Interval::new(&start, &end, params.clone()).params,
            // The first occurrence there is has nothing before it.
            Err(_) => Interval::new(&end, &end, params.clone()).params,
        }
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
    fn a_run_covers_the_time_since_the_occurrence_before() {
        let nightly = Schedule::cron("0 0 * * *", "Europe/Madrid").unwrap();
        let nightly = nightly.params(json!({ "city": "Madrid" })).interval();
        // Midnight of 26 October 2026 in Madrid, after a day of 25 hours.
        let params = nightly.run_params_at("2026-10-25T23:00:00Z".parse().unwrap());
        assert_eq!(
            params,
            json!({
                "city": "Madrid",
                "interval_start": "2026-10-25T00:00:00+02:00",
                "interval_end": "2026-10-26T00:00:00+01:00",
            })
        );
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
