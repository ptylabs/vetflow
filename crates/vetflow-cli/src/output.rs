//! Plain-text rendering: aligned tables, local times and short durations.

use jiff::Timestamp;
use jiff::tz::TimeZone;

/// Columns padded to the widest cell, counting characters, except the last one.
pub fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let header: Vec<String> = headers.iter().map(|h| (*h).to_owned()).collect();
    let mut out = String::new();
    for row in std::iter::once(&header).chain(rows) {
        let last = row.len().saturating_sub(1);
        for (i, (cell, width)) in row.iter().zip(&widths).enumerate() {
            if i == last {
                out.push_str(cell);
            } else {
                out.push_str(&format!("{cell:<width$}  "));
            }
        }
        out.truncate(out.trim_end().len());
        out.push('\n');
    }
    out
}

/// Unix milliseconds as local time, `2026-12-11 18:24:03`.
pub fn time(ms: i64) -> String {
    match Timestamp::from_millisecond(ms) {
        Ok(ts) => ts
            .to_zoned_datetime(TimeZone::system())
            .strftime("%Y-%m-%d %H:%M:%S")
            .to_string(),
        Err(_) => ms.to_string(),
    }
}

/// Unix milliseconds as local time without seconds, `18:24` when it is the same day as
/// `now` and `2026-12-11 18:24` when it is not.
pub fn moment(ms: i64, now: i64) -> String {
    let (moment, now) = (time(ms), time(now));
    let without_seconds = moment.rsplit_once(':').map_or(&*moment, |(rest, _)| rest);
    match without_seconds.split_once(' ') {
        Some((day, hour)) if now.starts_with(day) => hour.to_owned(),
        _ => without_seconds.to_owned(),
    }
}

/// `850ms`, `4.2s`, `3m05s`, `2h07m`.
pub fn duration(ms: i64) -> String {
    let ms = ms.max(0);
    match ms {
        0..1_000 => format!("{ms}ms"),
        1_000..60_000 => format!("{:.1}s", ms as f64 / 1_000.0),
        60_000..3_600_000 => format!("{}m{:02}s", ms / 60_000, ms % 60_000 / 1_000),
        _ => format!("{}h{:02}m", ms / 3_600_000, ms % 3_600_000 / 60_000),
    }
}

/// A cost in the currency of the prices, `0.0042`.
pub fn cost(cost: f64) -> String {
    format!("{cost:.4}")
}

/// The first 12 characters of a run id, enough to tell runs apart.
pub fn short(run_id: &str) -> &str {
    run_id.get(..12).unwrap_or(run_id)
}

pub fn or_dash(value: Option<String>) -> String {
    value.unwrap_or_else(|| "-".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_pick_a_readable_unit() {
        assert_eq!(duration(-5), "0ms");
        assert_eq!(duration(999), "999ms");
        assert_eq!(duration(4_250), "4.2s");
        assert_eq!(duration(185_000), "3m05s");
        assert_eq!(duration(7_620_000), "2h07m");
    }

    #[test]
    fn table_aligns_columns_and_trims_the_last() {
        let rows = vec![
            vec!["extract".into(), "done".into(), "".into()],
            vec!["a".into(), "running".into(), "x".into()],
        ];
        assert_eq!(
            table(&["TASK", "STATE", "NOTE"], &rows),
            "TASK     STATE    NOTE\nextract  done\na        running  x\n"
        );
    }
}
