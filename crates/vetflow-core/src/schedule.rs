//! When a flow starts on its own.

use std::str::FromStr;
use std::time::Duration;

use croner::Cron;
use jiff::civil::{Date, DateTime};
use jiff::tz::TimeZone;
use jiff::{Timestamp, ToSpan};
use serde_json::{Value, json};

use crate::files::Watched;
use crate::{Error, Interval, RunState};

/// What a due schedule does while the flow still has an unfinished run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Overlap {
    /// Let that occurrence go.
    Skip,
    /// Start one run once the flow has no unfinished run, however many occurrences passed.
    Wait,
    /// Start a run anyway, so runs of the flow may execute at the same time.
    Allow,
}

/// When the runs of a flow start, and their parameters.
#[derive(Debug, Clone)]
pub struct Schedule {
    when: When,
    tz: TimeZone,
    name: String,
    params: Value,
    overlap: Option<Overlap>,
    interval: bool,
    pub(crate) ends: Ends,
}

#[derive(Debug, Clone)]
enum When {
    Cron(Box<Cron>),
    At(Timestamp),
    /// Since the last time it started a run.
    Every(Duration),
    /// Since the last run of the flow ended.
    EveryAfterEnd(Duration),
    After(After),
    /// The name of the event.
    Event(String),
    Files(Watched),
}

/// How a run of another flow has to end to start one, for [`Schedule::after`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    Succeeded,
    Failed,
    /// However it ends, cancelled too.
    Ended,
}

impl Outcome {
    pub(crate) fn matches(self, state: RunState) -> bool {
        match self {
            Self::Succeeded => state == RunState::Succeeded,
            Self::Failed => state == RunState::Failed,
            Self::Ended => state.is_terminal(),
        }
    }
}

/// Runs of another flow that start one of this, for [`Schedule::after`].
///
/// ```
/// # use std::time::Duration;
/// # use vetflow_core::{After, Outcome, Schedule};
/// let half_an_hour = Duration::from_secs(30 * 60);
/// let after = After::new("export", Outcome::Succeeded).delay(half_an_hour);
/// let daily = After::new("readings", Outcome::Succeeded).count(4);
/// # let _ = (Schedule::after(after), Schedule::after(daily));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct After {
    flow: String,
    project: Option<String>,
    outcome: Outcome,
    count: u32,
    delay: Duration,
}

impl After {
    /// Each run of `flow`, in the same project, that ends like `outcome`.
    pub fn new(flow: impl Into<String>, outcome: Outcome) -> Self {
        Self {
            flow: flow.into(),
            project: None,
            outcome,
            count: 1,
            delay: Duration::ZERO,
        }
    }

    pub fn in_project(mut self, project: impl Into<String>) -> Self {
        self.project = Some(project.into());
        self
    }

    /// Starts one run for every so many of them.
    pub fn count(mut self, count: u32) -> Self {
        self.count = count;
        self
    }

    /// Waits this long after the last one ends.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }
}

/// The runs that a schedule waits for, as the store looks for them.
pub(crate) struct Anchor<'a> {
    pub project: &'a str,
    pub flow: &'a str,
    pub outcome: Outcome,
    pub count: usize,
    pub delay: Duration,
    /// Whether those that end before it has started its run count for the next.
    pub queues: bool,
}

/// When a schedule comes due next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Next {
    /// In Unix milliseconds.
    At(i64),
    /// Once the runs of its [`Anchor`] have ended.
    Waiting,
    Never,
}

impl From<Option<Timestamp>> for Next {
    fn from(next: Option<Timestamp>) -> Self {
        next.map_or(Self::Never, |at| Self::At(at.as_millisecond()))
    }
}

/// When a schedule stops for good, by whichever comes first.
#[derive(Debug, Clone, Default)]
pub(crate) struct Ends {
    /// The last moment it may start a run at, and how it was written.
    pub until: Option<(Timestamp, String)>,
    pub runs: Option<u32>,
    pub successes: Option<u32>,
}

impl Ends {
    /// Why a schedule that has started so many runs, and would come due next at
    /// `next`, is over, if it is.
    pub fn why(&self, started: u32, succeeded: u32, next: Next) -> Option<String> {
        if self.runs.is_some_and(|most| started >= most) {
            let runs = if started == 1 { "run" } else { "runs" };
            return Some(format!("it has started {started} {runs}"));
        }
        if self.successes.is_some_and(|wanted| succeeded >= wanted) {
            return Some(format!("{succeeded} of its runs succeeded"));
        }
        match (next, &self.until) {
            (Next::At(next), Some((last, text))) if next > last.as_millisecond() => {
                Some(format!("it was set until {text}"))
            }
            (Next::Never, _) => Some("it never comes due again".into()),
            _ => None,
        }
    }
}

impl Schedule {
    /// A cron expression of five fields, or six with seconds first, in an IANA
    /// time zone such as `Europe/Madrid`. On clock changes a fixed-time job still
    /// runs once that day.
    pub fn cron(expr: &str, tz: &str) -> Result<Self, Error> {
        let invalid = |why: String| Error::InvalidSchedule(format!("`{expr}` in {tz}, {why}"));
        let cron = Cron::from_str(expr).map_err(|e| invalid(e.to_string()))?;
        let schedule = Self {
            tz: TimeZone::get(tz).map_err(|e| invalid(e.to_string()))?,
            ..Self::new(When::Cron(Box::new(cron)), format!("cron {expr} {tz}"))
        };
        if schedule.next_after(Timestamp::now()).is_none() {
            return Err(invalid("it never happens".into()));
        }
        Ok(schedule)
    }

    /// Once, at a time such as `2026-12-24T09:00` in an IANA time zone. A daemon
    /// that was not running then starts the run when it starts, unless it had
    /// never seen the schedule before.
    pub fn at(time: &str, tz: &str) -> Result<Self, Error> {
        let invalid = |why: String| Error::InvalidSchedule(format!("`{time}` in {tz}, {why}"));
        let zone = TimeZone::get(tz).map_err(|e| invalid(e.to_string()))?;
        let at = time
            .parse::<Timestamp>()
            .ok()
            .or_else(|| moment(time, &zone))
            .ok_or_else(|| invalid("it is not a time such as 2026-12-24T09:00".into()))?;
        // The store keeps milliseconds. With anything finer, the time would still be
        // ahead right after the run that it started.
        let at = Timestamp::from_millisecond(at.as_millisecond())
            .map_err(|err| invalid(err.to_string()))?;
        Ok(Self {
            tz: zone,
            ..Self::new(When::At(at), format!("at {time} {tz}"))
        })
    }

    /// Now, and then again this long after each run it starts. A day is always 24
    /// hours, also across a clock change.
    pub fn every(every: Duration) -> Self {
        Self::new(When::Every(every), format!("every {}", length(every)))
    }

    /// Now, and then again this long after the last run of the flow ends, whoever
    /// started that one.
    pub fn every_after_end(every: Duration) -> Self {
        let name = format!("{} after the last run ends", length(every));
        Self::new(When::EveryAfterEnd(every), name)
    }

    /// When runs of another flow end. The run gets their ids in the param
    /// `after_runs`, a list, and [`TaskCtx::output_of`](crate::TaskCtx::output_of)
    /// reads what they returned. Only those that end after the daemon first sees
    /// this schedule count, each one once, also when no daemon was running then.
    pub fn after(after: After) -> Self {
        let which = match after.outcome {
            Outcome::Succeeded => "succeeded ",
            Outcome::Failed => "failed ",
            Outcome::Ended => "",
        };
        let flow = match &after.project {
            Some(project) => format!("{project}/{}", after.flow),
            None => after.flow.clone(),
        };
        let mut name = match after.count {
            1 => format!("after each {which}run of {flow}"),
            count => format!("after {count} {which}runs of {flow}"),
        };
        if !after.delay.is_zero() {
            name = format!("{} {name}", length(after.delay));
        }
        Self::new(When::After(after), name)
    }

    /// Each time that [`Store::send_event`](crate::Store::send_event) sends an event
    /// of this name to the project of the flow. The run gets its data in the param
    /// `event`. Only those sent after the daemon first sees this schedule count,
    /// each one once, also when no daemon was running then.
    pub fn on_event(event: impl Into<String>) -> Self {
        let event = event.into();
        let name = format!("on event {event}");
        Self::new(When::Event(event), name)
    }

    /// When a file that matches a path such as `inbox/*.csv` appears or changes.
    /// `**` matches any folders, and a path that is not absolute begins in the
    /// folder of the process. The run gets the absolute paths in the param `files`,
    /// a list. Files that change together go in one run, once all of them have
    /// stayed the same for a while, see [`Schedule::settle`]. Those that were there
    /// when the daemon first saw this schedule only count if they change, and what
    /// changes while no daemon runs counts when one starts.
    pub fn on_change(files: &str) -> Result<Self, Error> {
        let name = format!("when {files} changes");
        if let Err(err) = glob::Pattern::new(files) {
            return Err(Error::InvalidSchedule(format!("{name}, {err}")));
        }
        let watched = Watched {
            pattern: files.into(),
            settle: Duration::from_secs(2),
        };
        Ok(Self::new(When::Files(watched), name))
    }

    /// How long the files of [`Schedule::on_change`] have to stay the same before a
    /// run gets them, 2 seconds by default. It is what tells a file that is
    /// complete from one that someone is still writing.
    pub fn settle(mut self, settle: Duration) -> Self {
        if let When::Files(watched) = &mut self.when {
            watched.settle = settle;
        }
        self
    }

    fn new(when: When, name: String) -> Self {
        Self {
            when,
            tz: TimeZone::UTC,
            name,
            params: json!({}),
            overlap: None,
            interval: false,
            ends: Ends::default(),
        }
    }

    /// Parameters given to every run this schedule starts.
    pub fn params(mut self, params: Value) -> Self {
        self.params = params;
        self
    }

    /// What to do when the flow still has an unfinished run as this comes due.
    /// A cron or a [`Schedule::every`] skips by default, and the others wait.
    pub fn on_overlap(mut self, overlap: Overlap) -> Self {
        self.overlap = Some(overlap);
        self
    }

    /// Gives each run of a cron the params `interval_start` and `interval_end`, the
    /// occurrence before the one that starts it and that one. They have the form
    /// of a [`Backfill`](crate::Backfill), so the runs of a schedule at midnight
    /// count as the days of a backfill in the same time zone.
    pub fn interval(mut self) -> Self {
        self.interval = true;
        self
    }

    /// The IANA time zone that a later [`Schedule::until`] is in, for a schedule
    /// that was made without one. It is UTC otherwise.
    pub fn in_tz(mut self, tz: &str) -> Result<Self, Error> {
        self.tz = TimeZone::get(tz)
            .map_err(|err| Error::InvalidSchedule(format!("{} in {tz}, {err}", self.name)))?;
        Ok(self)
    }

    /// Ends the schedule after `last`, which is a day such as `2027-03-31`, itself
    /// included, or a time such as `2027-03-31T18:00`, both in its time zone.
    pub fn until(mut self, last: &str) -> Result<Self, Error> {
        let end = end_of(last, &self.tz)
            .ok_or_else(|| Error::InvalidSchedule(format!("`{last}` is not a day or a time")))?;
        self.ends.until = Some((end, last.to_owned()));
        Ok(self)
    }

    /// Ends the schedule once it has started this many runs, however they end.
    pub fn max_runs(mut self, runs: u32) -> Self {
        self.ends.runs = Some(runs);
        self
    }

    /// Ends the schedule once this many of its runs have succeeded, such as one
    /// for an import that is tried until it works.
    pub fn until_succeeded(mut self, times: u32) -> Self {
        self.ends.successes = Some(times);
        self
    }

    /// First occurrence strictly after `t`, or `None` if there are no more.
    pub fn next_after(&self, t: Timestamp) -> Option<Timestamp> {
        match &self.when {
            When::Cron(cron) => {
                let local = t.to_zoned_datetime(self.tz.clone());
                let next = cron.find_next_occurrence(&local, false).ok()?;
                Some(next.timestamp())
            }
            When::At(at) => (*at > t).then_some(*at),
            When::Every(every) => t.checked_add(*every).ok(),
            When::EveryAfterEnd(_) | When::After(_) | When::Event(_) | When::Files(_) => None,
        }
    }

    /// When it comes due for the first time, seen at `now`.
    pub(crate) fn first(&self, now: Timestamp) -> Next {
        match self.when {
            When::Every(_) | When::EveryAfterEnd(_) => Next::At(now.as_millisecond()),
            When::After(_) | When::Event(_) | When::Files(_) => Next::Waiting,
            When::Cron(_) | When::At(_) => self.next_after(now).into(),
        }
    }

    /// When it comes due after it started a run at `now`.
    pub(crate) fn following(&self, now: Timestamp) -> Next {
        match self.when {
            When::EveryAfterEnd(_) | When::After(_) | When::Event(_) | When::Files(_) => {
                Next::Waiting
            }
            _ => self.next_after(now).into(),
        }
    }

    /// The runs it waits for, for a flow of that project and name.
    pub(crate) fn anchor<'a>(&'a self, project: &'a str, flow: &'a str) -> Option<Anchor<'a>> {
        match &self.when {
            When::After(after) => Some(Anchor {
                project: after.project.as_deref().unwrap_or(project),
                flow: &after.flow,
                outcome: after.outcome,
                count: usize::try_from(after.count).unwrap_or(usize::MAX),
                delay: after.delay,
                queues: true,
            }),
            When::EveryAfterEnd(every) => Some(Anchor {
                project,
                flow,
                outcome: Outcome::Ended,
                count: 1,
                delay: *every,
                queues: false,
            }),
            _ => None,
        }
    }

    /// The name of the event that starts its runs, for one made with
    /// [`Schedule::on_event`].
    pub(crate) fn event(&self) -> Option<&str> {
        match &self.when {
            When::Event(name) => Some(name),
            _ => None,
        }
    }

    /// The files that start its runs, for one made with [`Schedule::on_change`].
    pub(crate) fn watched(&self) -> Option<&Watched> {
        match &self.when {
            When::Files(watched) => Some(watched),
            _ => None,
        }
    }

    /// Whether it comes due at some time, and not when something arrives.
    pub(crate) fn has_times(&self) -> bool {
        self.event().is_none() && self.watched().is_none()
    }

    /// Why it makes no sense for a flow, if it does not.
    pub(crate) fn unfit(&self, project: &str, flow: &str) -> Option<String> {
        let name = &self.name;
        match &self.when {
            When::Every(every) | When::EveryAfterEnd(every) if every.is_zero() => {
                Some(format!("{name}, which leaves no time in between"))
            }
            When::After(after) if after.count == 0 => Some(format!("{name}, which are none")),
            When::After(after)
                if after.flow == flow && after.project.as_deref().unwrap_or(project) == project =>
            {
                Some(format!(
                    "{name}, which is the flow itself, use `every_after_end` for that"
                ))
            }
            When::Event(name) if name.is_empty() => Some("on an event without a name".into()),
            When::Cron(_) => None,
            _ if self.interval => Some(format!("{name}, and only a cron has intervals")),
            _ => None,
        }
    }

    pub(crate) fn run_params(&self) -> &Value {
        &self.params
    }

    /// The params of the run that the occurrence at `due` starts, after the runs
    /// it waited for, if any.
    pub(crate) fn run_params_at(&self, due: Timestamp, after: &[String]) -> Value {
        let Value::Object(params) = &self.params else {
            return self.params.clone();
        };
        let cron = match &self.when {
            When::Cron(cron) if self.interval => cron,
            When::After(_) => return self.run_params_with("after_runs", after.into()),
            _ => return self.params.clone(),
        };
        let end = due.to_zoned_datetime(self.tz.clone());
        match cron.find_previous_occurrence(&end, false) {
            Ok(start) => Interval::new(&start, &end, params.clone()).params,
            // The first occurrence there is has nothing before it.
            Err(_) => Interval::new(&end, &end, params.clone()).params,
        }
    }

    /// The params of a run, with one more that says what started it.
    pub(crate) fn run_params_with(&self, name: &str, value: Value) -> Value {
        let mut params = self.params.clone();
        if let Value::Object(params) = &mut params {
            params.insert(name.into(), value);
        }
        params
    }

    pub(crate) fn overlap(&self) -> Overlap {
        self.overlap.unwrap_or(match self.when {
            When::Cron(_) | When::Every(_) => Overlap::Skip,
            _ => Overlap::Wait,
        })
    }

    /// Readable form, such as `cron 0 3 * * * Europe/Madrid`.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// The last moment that `text` covers, a day or a time.
fn end_of(text: &str, tz: &TimeZone) -> Option<Timestamp> {
    if let Ok(at) = text.parse::<Timestamp>() {
        return Some(at);
    }
    if text.contains(['T', ' ']) {
        return moment(text, tz);
    }
    let next = text.parse::<Date>().ok()?.tomorrow().ok()?;
    let next = next.to_zoned_datetime(tz.clone()).ok()?;
    next.timestamp().checked_sub(1.millisecond()).ok()
}

/// A time such as `2027-03-31T18:00` in a time zone.
fn moment(text: &str, tz: &TimeZone) -> Option<Timestamp> {
    let time = text.parse::<DateTime>().ok()?;
    Some(time.to_zoned_datetime(tz.clone()).ok()?.timestamp())
}

/// A length of time in its largest whole unit, such as `6h`.
fn length(time: Duration) -> String {
    let seconds = time.as_secs();
    let units = [(86_400, "d"), (3_600, "h"), (60, "m")];
    match units.iter().find(|(unit, _)| seconds.is_multiple_of(*unit)) {
        _ if time.subsec_nanos() > 0 || seconds == 0 => format!("{time:?}"),
        Some((unit, name)) => format!("{}{name}", seconds / unit),
        None => format!("{seconds}s"),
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
        let params = nightly.run_params_at("2026-10-25T23:00:00Z".parse().unwrap(), &[]);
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
    fn the_last_day_is_included_and_belongs_to_the_time_zone() {
        let nightly = Schedule::cron("0 0 * * *", "Europe/Madrid").unwrap();
        let ms = |at: &str| Next::At(at.parse::<Timestamp>().unwrap().as_millisecond());
        let over = |last: &str, next: &str| {
            let schedule = nightly.clone().until(last).unwrap();
            schedule.ends.why(0, 0, ms(next)).is_some()
        };
        assert!(!over("2027-03-31", "2027-03-31T21:59:59Z"));
        assert!(over("2027-03-31", "2027-03-31T22:00:00Z"));
        assert!(!over("2027-03-31T18:00", "2027-03-31T16:00:00Z"));
        assert!(over("2027-03-31T18:00", "2027-03-31T16:00:01Z"));
        assert!(over("2027-03-31T18:00Z", "2027-03-31T18:00:01Z"));
        assert!(nightly.until("next spring").is_err());
    }

    #[test]
    fn a_time_finer_than_the_store_keeps_comes_due_once() {
        let schedule = Schedule::at("2026-12-26T03:36:57.697902715Z", "UTC").unwrap();
        let before = "2026-12-26T03:00:00Z".parse().unwrap();
        let Next::At(due) = schedule.first(before) else {
            panic!("it never comes due");
        };
        let started = Timestamp::from_millisecond(due).unwrap();
        assert!(matches!(schedule.following(started), Next::Never));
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
