//! Running a flow once for each interval of a range of dates, such as one run
//! per day of a month.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use jiff::civil::Date;
use jiff::tz::TimeZone;
use jiff::{Span, ToSpan, ZonedDateTime};
use serde_json::{Map, Value};
use tokio::task::JoinSet;

use crate::{Engine, Error, Flow, RunState, Store};

/// The most intervals of one backfill, so that a slip such as a minute in place
/// of a month does not start a million runs.
const MOST: usize = 100_000;
/// How often a run that another process holds is looked at.
const POLL: Duration = Duration::from_millis(500);

/// The runs of a flow over a range of dates, one per interval. Each gets the run
/// params `interval_start` and `interval_end`, as `2026-11-01T00:00:00+01:00`,
/// and an interval starts where the one before it ended.
///
/// ```
/// use vetflow_core::Backfill;
///
/// let november = Backfill::new("2026-11-01", "2026-11-30", "1d")?.parallel(2);
/// assert_eq!(november.intervals().len(), 30);
/// # Ok::<(), vetflow_core::Error>(())
/// ```
#[derive(Debug, Clone)]
pub struct Backfill {
    from: Date,
    to: Date,
    every: Span,
    tz: TimeZone,
    params: Map<String, Value>,
    pub(crate) parallel: usize,
    force: bool,
}

/// One interval of a [`Backfill`], and the params of its run.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Interval {
    pub start: String,
    pub end: String,
    pub params: Value,
}

/// An interval of a backfill with the run that covers it so far, if any.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Covered {
    pub interval: Interval,
    pub run: Option<(String, RunState)>,
}

impl Interval {
    /// Its run params are `params` and the two ends of the interval.
    pub(crate) fn new(
        start: &ZonedDateTime,
        end: &ZonedDateTime,
        mut params: Map<String, Value>,
    ) -> Self {
        let text = |at: &ZonedDateTime| at.strftime("%Y-%m-%dT%H:%M:%S%:z").to_string();
        let (start, end) = (text(start), text(end));
        params.insert("interval_start".into(), start.as_str().into());
        params.insert("interval_end".into(), end.as_str().into());
        Self {
            start,
            end,
            params: params.into(),
        }
    }
}

impl Covered {
    /// Whether nothing is left to do for the interval.
    pub fn is_done(&self) -> bool {
        matches!(self.run, Some((_, RunState::Succeeded)))
    }

    /// The run of the interval that has not finished, which is continued
    /// instead of starting another one.
    pub fn unfinished(&self) -> Option<&str> {
        let (run, state) = self.run.as_ref()?;
        (!state.is_terminal()).then_some(run)
    }
}

impl Backfill {
    /// From the start of the day `from` to the end of the day `to`, in steps of
    /// `every`, such as `1d`, `6h`, `1w` or `1mo`. The days are in UTC unless
    /// [`Backfill::time_zone`] says otherwise. When the last interval would go
    /// past the end it still covers its whole length.
    pub fn new(from: &str, to: &str, every: &str) -> Result<Self, Error> {
        let day = |text: &str| {
            text.parse::<Date>()
                .map_err(|_| invalid(format!("`{text}` is not a day such as 2026-11-01")))
        };
        let backfill = Self {
            from: day(from)?,
            to: day(to)?,
            every: every
                .parse()
                .ok()
                .filter(|span: &Span| span.is_positive())
                .ok_or_else(|| {
                    invalid(format!(
                        "`{every}` is not a length of time such as 1d, 6h or 1mo"
                    ))
                })?,
            tz: TimeZone::UTC,
            params: Map::new(),
            parallel: 1,
            force: false,
        };
        if backfill.to < backfill.from {
            return Err(invalid(format!("it ends at {to}, before {from}")));
        }
        backfill.checked()
    }

    /// The IANA time zone where the days begin and end, such as `Europe/Madrid`.
    pub fn time_zone(mut self, tz: &str) -> Result<Self, Error> {
        self.tz = TimeZone::get(tz).map_err(|err| invalid(err.to_string()))?;
        self.checked()
    }

    /// Params that every run gets besides those of its interval.
    pub fn params(mut self, params: Map<String, Value>) -> Self {
        self.params = params;
        self
    }

    /// How many runs execute at the same time, one by default.
    pub fn parallel(mut self, runs: usize) -> Self {
        self.parallel = runs.max(1);
        self
    }

    /// Runs the intervals that already have a succeeded run too.
    pub fn force(mut self) -> Self {
        self.force = true;
        self
    }

    pub fn intervals(&self) -> Vec<Interval> {
        let bounds = self.bounds().unwrap_or_default();
        bounds
            .windows(2)
            .map(|bound| Interval::new(&bound[0], &bound[1], self.params.clone()))
            .collect()
    }

    fn checked(self) -> Result<Self, Error> {
        self.bounds().map(|_| self)
    }

    /// Where each interval starts, and where the last one ends. Each is counted
    /// from the first day and not from the one before, so a month that began on
    /// a 31st does not drift.
    fn bounds(&self) -> Result<Vec<ZonedDateTime>, Error> {
        let out_of_range = |err: jiff::Error| invalid(err.to_string());
        let first = self
            .from
            .to_zoned_datetime(self.tz.clone())
            .map_err(out_of_range)?;
        let end = self
            .to
            .checked_add(1.day())
            .and_then(|day| day.to_zoned_datetime(self.tz.clone()))
            .map_err(out_of_range)?;
        let mut bounds = vec![first.clone()];
        while bounds.last().is_some_and(|last| *last < end) {
            if bounds.len() > MOST {
                return Err(invalid(format!("it has more than {MOST} intervals")));
            }
            let steps = i64::try_from(bounds.len()).unwrap_or(i64::MAX);
            let next = self
                .every
                .checked_mul(steps)
                .and_then(|span| first.checked_add(span))
                .map_err(out_of_range)?;
            bounds.push(next);
        }
        Ok(bounds)
    }
}

fn invalid(why: String) -> Error {
    Error::InvalidBackfill(why)
}

impl Store {
    /// The intervals of a backfill of a flow, in order, each with its run. A run
    /// covers an interval when it has exactly its params, wherever it was started
    /// from. The one that succeeded counts before the others, and then the newest.
    ///
    /// With [`Backfill::force`] only unfinished runs count.
    pub fn covered(
        &self,
        project: &str,
        flow: &str,
        backfill: &Backfill,
    ) -> Result<Vec<Covered>, Error> {
        let mut runs: HashMap<Value, (String, RunState)> = HashMap::new();
        for (run, state) in self.own_runs(project, flow)? {
            if backfill.force && state.is_terminal() {
                continue;
            }
            let params = match self.params(&run) {
                Ok(params) => params,
                Err(Error::RunKeyGone(_)) => continue,
                Err(err) => return Err(err),
            };
            let known = runs.get(&params).map(|(_, state)| *state);
            if known != Some(RunState::Succeeded) {
                runs.insert(params, (run, state));
            }
        }
        let intervals = backfill.intervals().into_iter();
        Ok(intervals
            .map(|interval| Covered {
                run: runs.remove(&interval.params),
                interval,
            })
            .collect())
    }
}

impl Engine {
    /// Runs the flow once for each interval of `backfill` that no succeeded run
    /// covers yet, and gives every interval with the run it has now. Unfinished
    /// runs of the same intervals are continued, so a backfill that was stopped
    /// goes on where it was when it is called again. A run that fails does not
    /// stop the others.
    pub async fn backfill(&self, flow: &Flow, backfill: &Backfill) -> Result<Vec<Covered>, Error> {
        flow.check()?;
        let mut intervals =
            Store::open(&self.store_path)?.covered(flow.project(), flow.name(), backfill)?;
        let flow = Arc::new(flow.clone());
        let mut left: VecDeque<usize> = (0..intervals.len())
            .filter(|&i| !intervals[i].is_done())
            .collect();
        let mut running = JoinSet::new();
        while !left.is_empty() || !running.is_empty() {
            while running.len() < backfill.parallel
                && let Some(i) = left.pop_front()
            {
                let (engine, flow) = (self.clone(), Arc::clone(&flow));
                let covered = intervals[i].clone();
                running.spawn(async move { (i, engine.cover(&flow, covered).await) });
            }
            match running.join_next().await {
                Some(Ok((i, run))) => intervals[i].run = Some(run?),
                Some(Err(err)) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
                Some(Err(_)) | None => {}
            }
        }
        Ok(intervals)
    }

    /// Runs one interval, or continues its unfinished run, waiting while another
    /// process has it.
    async fn cover(&self, flow: &Flow, covered: Covered) -> Result<(String, RunState), Error> {
        let Some(run) = covered.unfinished() else {
            let report = self.run(flow, covered.interval.params).await?;
            return Ok((report.run_id, report.state));
        };
        loop {
            match self.resume(flow, run).await {
                Err(Error::RunBusy(_) | Error::LeaseLost(_)) => tokio::time::sleep(POLL).await,
                Err(Error::RunFinished(run, state)) => return Ok((run, state)),
                Err(err) => return Err(err),
                Ok(report) => return Ok((report.run_id, report.state)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn starts(backfill: &Backfill) -> Vec<String> {
        let intervals = backfill.intervals().into_iter();
        intervals.map(|interval| interval.start).collect()
    }

    #[test]
    fn intervals_follow_each_other_across_clock_changes_and_short_months() {
        // On 25 October 2026 the day has 25 hours in Madrid.
        let days = Backfill::new("2026-10-24", "2026-10-26", "1d").unwrap();
        let days = days.time_zone("Europe/Madrid").unwrap();
        let expected = [
            "2026-10-24T00:00:00+02:00",
            "2026-10-25T00:00:00+02:00",
            "2026-10-26T00:00:00+01:00",
        ];
        assert_eq!(starts(&days), expected);
        let intervals = days.intervals();
        assert!(intervals.windows(2).all(|two| two[0].end == two[1].start));
        assert_eq!(intervals[2].end, "2026-10-27T00:00:00+01:00");

        let months = Backfill::new("2026-01-31", "2026-03-31", "1mo").unwrap();
        let expected = ["2026-01-31", "2026-02-28", "2026-03-31"];
        assert_eq!(
            starts(&months),
            expected.map(|day| format!("{day}T00:00:00+00:00"))
        );
        assert_eq!(
            starts(&Backfill::new("2026-11-01", "2026-11-01", "6h").unwrap()).len(),
            4
        );
    }

    #[test]
    fn a_range_that_makes_no_sense_is_refused() {
        for (from, to, every) in [
            ("yesterday", "2026-11-01", "1d"),
            ("2026-11-02", "2026-11-01", "1d"),
            ("2026-11-01", "2026-11-01", "often"),
            ("2026-11-01", "2026-11-01", "0d"),
            ("2026-11-01", "2026-11-01", "-1d"),
            ("2020-01-01", "2026-11-01", "1m"),
        ] {
            let refused = Backfill::new(from, to, every);
            assert!(
                matches!(refused, Err(Error::InvalidBackfill(_))),
                "{from} {to} {every}"
            );
        }
        let day = Backfill::new("2026-11-01", "2026-11-01", "1d").unwrap();
        assert!(day.time_zone("Europe/Nowhere").is_err());
    }
}
