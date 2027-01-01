//! Checks that a number in the output of a task is not far from its usual value.

use serde_json::Value;

use crate::{Task, TaskError, Verdict};

/// How far a number may be from its usual value, which is the median of the earlier
/// runs. For [`Task::usual`].
#[derive(Debug, Clone, PartialEq)]
pub struct Usual {
    within: f64,
    last: usize,
    at_least: usize,
    across: Vec<String>,
}

impl Usual {
    /// Lets the number be this fraction of the usual one above or below it, so 0.4
    /// for 40%. It looks at the last 10 runs, and needs 3.
    pub fn within(fraction: f64) -> Self {
        Self {
            within: fraction,
            last: 10,
            at_least: 3,
            across: Vec::new(),
        }
    }

    /// Looks at up to this many earlier runs.
    pub fn last(self, runs: usize) -> Self {
        Self { last: runs, ..self }
    }

    /// With fewer earlier runs than these every number passes.
    pub fn at_least(self, runs: usize) -> Self {
        Self {
            at_least: runs,
            ..self
        }
    }

    /// Also looks at runs with other values of these params, such as the day.
    /// Without it only runs with the same params count.
    pub fn across<I, S>(self, params: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            across: params.into_iter().map(Into::into).collect(),
            ..self
        }
    }

    /// Why it could never pass or never compare anything.
    #[doc(hidden)]
    pub fn unfit(&self) -> Option<String> {
        Some(if !self.within.is_finite() || self.within <= 0.0 {
            format!("within must be over 0, not {}", self.within)
        } else if self.at_least == 0 {
            "at_least must be 1 or more".into()
        } else if self.last < self.at_least {
            let (last, at_least) = (self.last, self.at_least);
            format!("it looks at the last {last} runs and needs at least {at_least}")
        } else {
            return None;
        })
    }

    /// What `number` deserves, next to the same one of the earlier runs.
    #[doc(hidden)]
    pub fn judge(&self, number: f64, mut earlier: Vec<f64>) -> Verdict {
        let runs = earlier.len();
        if runs < self.at_least {
            return Verdict::Note(format!(
                "{number}, with too few earlier runs to compare, {runs} of {}",
                self.at_least
            ));
        }
        earlier.sort_by(f64::total_cmp);
        let middle = runs / 2;
        let usual = match runs % 2 {
            1 => earlier[middle],
            _ => f64::midpoint(earlier[middle - 1], earlier[middle]),
        };
        let percent = self.within * 100.0;
        if (number - usual).abs() <= self.within * usual.abs() {
            Verdict::Note(format!("{number}, and the usual is {usual}"))
        } else {
            Verdict::Reject(format!(
                "{number} is more than {percent}% away from the usual {usual}, the median of {runs} earlier runs"
            ))
        }
    }
}

impl Task {
    /// A verifier called `name` that rejects an output when the number that `number`
    /// takes from it is far from what it was in earlier runs, such as a count of rows
    /// that drops by half. An earlier output that `number` fails on is left out. While there are too few earlier runs it passes and says so.
    ///
    /// ```
    /// # use vetflow_core::{Task, TaskError, Usual};
    /// # use serde_json::json;
    /// let orders = Task::new("orders", |_| async { Ok(json!({ "rows": 1200 })) })
    ///     .usual("rows", Usual::within(0.4).across(["day"]), |orders| {
    ///         orders["rows"].as_f64().ok_or_else(|| TaskError::msg("no rows"))
    ///     });
    /// ```
    pub fn usual<F>(mut self, name: impl Into<String>, usual: Usual, number: F) -> Self
    where
        F: Fn(&Value) -> Result<f64, TaskError> + Clone + Send + Sync + 'static,
    {
        let name = name.into();
        if let Some(why) = usual.unfit() {
            self.unfit_verifier = Some(format!("a wrong verifier `{name}`, {why}"));
        }
        self.verify(name, move |check| {
            let (usual, number) = (usual.clone(), number.clone());
            async move {
                let across: Vec<&str> = usual.across.iter().map(String::as_str).collect();
                let earlier = check.earlier(usual.last, &across).await?;
                // One that older code returned in another shape has no number to give.
                let earlier = earlier.iter().filter_map(|output| number(output).ok());
                Ok(usual.judge(number(&check.output)?, earlier.collect()))
            }
        })
    }
}
