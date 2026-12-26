//! The endpoint that Prometheus reads, see [`Daemon::metrics`](crate::Daemon::metrics).
//!
//! The figures come from the transitions that the store gains while the daemon
//! runs, so the engine does nothing for them, and nobody pays when nobody asks.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write;
use std::net::SocketAddr;
use std::time::Duration;

use rusqlite::params;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

use crate::engine::SPAWNED_BY;
use crate::store::now_ms;
use crate::{Error, RunState, Store, TaskState};

/// The upper bounds of the histogram of durations, in seconds.
const BUCKETS: [f64; 10] = [
    0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 900.0, 3_600.0, 14_400.0,
];

/// The longest request that is read, and for how long.
const MAX_REQUEST: usize = 8 * 1024;
const PATIENCE: Duration = Duration::from_secs(5);

/// A project and a flow of it.
type FlowKey = (String, String);

pub(crate) struct Metrics {
    store: Store,
    /// Only the flows of this daemon count, so that two that share a store do not
    /// report the same runs.
    flows: BTreeSet<FlowKey>,
    /// The last transition that was counted.
    seen: i64,
    started: BTreeMap<FlowKey, u64>,
    ended: BTreeMap<(FlowKey, &'static str), u64>,
    attempts: BTreeMap<(FlowKey, String, &'static str), u64>,
    durations: BTreeMap<(FlowKey, String), Histogram>,
    /// The attempts that are running, by run and task, and since when.
    running: HashMap<(String, String), (FlowKey, i64)>,
}

#[derive(Default)]
struct Histogram {
    /// How many fell in each bucket, without those of the ones before.
    counts: [u64; BUCKETS.len()],
    count: u64,
    seconds: f64,
}

impl Histogram {
    fn add(&mut self, seconds: f64) {
        self.count += 1;
        self.seconds += seconds;
        if let Some(bucket) = BUCKETS.iter().position(|most| seconds <= *most) {
            self.counts[bucket] += 1;
        }
    }
}

impl Metrics {
    /// Counts from now on.
    pub fn new(store: Store, flows: BTreeSet<FlowKey>) -> Result<Self, Error> {
        let seen =
            store
                .conn
                .query_row("SELECT COALESCE(MAX(seq), 0) FROM transitions", [], |r| {
                    r.get(0)
                })?;
        // From zero, since Prometheus sees no increase in a count that appears.
        let mut ended = BTreeMap::new();
        for flow in &flows {
            for state in [RunState::Succeeded, RunState::Failed, RunState::Cancelled] {
                ended.insert((flow.clone(), state.as_str()), 0);
            }
        }
        Ok(Self {
            store,
            started: flows.iter().map(|flow| (flow.clone(), 0)).collect(),
            flows,
            seen,
            ended,
            attempts: BTreeMap::new(),
            durations: BTreeMap::new(),
            running: HashMap::new(),
        })
    }

    /// Counts what has happened since the last time.
    fn update(&mut self) -> Result<(), Error> {
        let mut new = self.store.conn.prepare_cached(
            "SELECT t.seq, r.project, r.flow, t.run_id, t.task, t.state, t.at,
                    t.output IS NOT NULL OR t.actor LIKE ?2 || '%',
                    t.task IS NULL AND NOT EXISTS (
                        SELECT 1 FROM transitions before
                        WHERE before.run_id = t.run_id AND before.task IS NULL
                          AND before.seq < t.seq)
             FROM transitions t JOIN runs r ON r.id = t.run_id
             WHERE t.seq > ?1 ORDER BY t.seq",
        )?;
        let mut rows = new.query(params![self.seen, SPAWNED_BY])?;
        while let Some(row) = rows.next()? {
            self.seen = row.get(0)?;
            let flow: FlowKey = (row.get(1)?, row.get(2)?);
            if !self.flows.contains(&flow) {
                continue;
            }
            let state: String = row.get(5)?;
            let Some(task) = row.get::<_, Option<String>>(4)? else {
                if row.get(8)? {
                    *self.started.entry(flow.clone()).or_default() += 1;
                }
                let state: RunState = state.parse().map_err(Error::Corrupt)?;
                if state.is_terminal() {
                    *self.ended.entry((flow, state.as_str())).or_default() += 1;
                }
                continue;
            };
            let state: TaskState = state.parse().map_err(Error::Corrupt)?;
            let at: i64 = row.get(6)?;
            let attempt = (row.get::<_, String>(3)?, task);
            if let Some((flow, since)) = self.running.remove(&attempt) {
                let task = without_instance(&attempt.1).to_owned();
                let seconds = (at - since) as f64 / 1_000.0;
                let result = match state {
                    TaskState::Failed => "failed",
                    TaskState::Pending => "retried",
                    TaskState::Cancelled => "cancelled",
                    _ => "succeeded",
                };
                let key = (flow.clone(), task.clone(), result);
                *self.attempts.entry(key).or_default() += 1;
                self.durations.entry((flow, task)).or_default().add(seconds);
            }
            // A mapped or spawned task and a flow run while others do the work.
            let without_work: bool = row.get(7)?;
            if state == TaskState::Running && !without_work {
                self.running.insert(attempt, (flow, at));
            }
        }
        Ok(())
    }

    /// Everything in the text format of Prometheus.
    fn render(&mut self) -> Result<String, Error> {
        self.update()?;
        let mut out = String::new();
        let head = |out: &mut String, name: &str, kind: &str, help: &str| {
            let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
        };

        let name = "vetflow_runs_started_total";
        head(&mut out, name, "counter", "Runs that began.");
        for (flow, count) in &self.started {
            let _ = writeln!(out, "{name}{{{}}} {count}", of_flow(flow));
        }

        let name = "vetflow_runs_ended_total";
        head(
            &mut out,
            name,
            "counter",
            "Runs that ended, by how they did.",
        );
        for ((flow, state), count) in &self.ended {
            let _ = writeln!(out, "{name}{{{},state=\"{state}\"}} {count}", of_flow(flow));
        }

        let name = "vetflow_task_attempts_total";
        let help = "Attempts that ended. One that is tried again counts as retried.";
        head(&mut out, name, "counter", help);
        for ((flow, task, result), count) in &self.attempts {
            let of_task = of_task(flow, task);
            let _ = writeln!(out, "{name}{{{of_task},result=\"{result}\"}} {count}");
        }

        let name = "vetflow_task_duration_seconds";
        let help = "How long each attempt took, without its verifiers.";
        head(&mut out, name, "histogram", help);
        for ((flow, task), histogram) in &self.durations {
            let of_task = of_task(flow, task);
            let mut below = 0;
            for (most, count) in BUCKETS.iter().zip(histogram.counts) {
                below += count;
                let _ = writeln!(out, "{name}_bucket{{{of_task},le=\"{most}\"}} {below}");
            }
            let (count, seconds) = (histogram.count, histogram.seconds);
            let _ = writeln!(out, "{name}_bucket{{{of_task},le=\"+Inf\"}} {count}");
            let _ = writeln!(out, "{name}_sum{{{of_task}}} {seconds}");
            let _ = writeln!(out, "{name}_count{{{of_task}}} {count}");
        }

        let name = "vetflow_tasks_running";
        head(&mut out, name, "gauge", "Attempts running right now.");
        let mut running: BTreeMap<&FlowKey, u64> =
            self.flows.iter().map(|flow| (flow, 0)).collect();
        for (flow, _) in self.running.values() {
            *running.entry(flow).or_default() += 1;
        }
        for (flow, count) in running {
            let _ = writeln!(out, "{name}{{{}}} {count}", of_flow(flow));
        }

        let name = "vetflow_pool_waiting_runs";
        let help = "Runs that wait for their turn in a pool, of any flow of the store.";
        head(&mut out, name, "gauge", help);
        for (pool, count) in self.store.waiting_by_pool()? {
            let _ = writeln!(out, "{name}{{pool=\"{}\"}} {count}", escaped(&pool));
        }

        let name = "vetflow_next_run_timestamp_seconds";
        let help = "When the next schedule of the flow comes due, in Unix time.";
        head(&mut out, name, "gauge", help);
        let mut next: BTreeMap<FlowKey, i64> = BTreeMap::new();
        for schedule in self.store.schedules()? {
            let flow = (schedule.project, schedule.flow);
            if let Some(at) = schedule.next_run.filter(|_| self.flows.contains(&flow)) {
                next.entry(flow)
                    .and_modify(|first| *first = at.min(*first))
                    .or_insert(at);
            }
        }
        for (flow, at) in &next {
            let seconds = *at as f64 / 1_000.0;
            let _ = writeln!(out, "{name}{{{}}} {seconds}", of_flow(flow));
        }
        Ok(out)
    }

    /// Answers one request after another until `shutdown`.
    pub async fn serve(mut self, listener: TcpListener, shutdown: CancellationToken) {
        loop {
            let accepted = tokio::select! {
                () = shutdown.cancelled() => return,
                accepted = listener.accept() => accepted,
            };
            let answered = match accepted {
                Ok((stream, _)) => tokio::time::timeout(PATIENCE, self.answer(stream)).await,
                Err(err) => {
                    // Such as too many open files, which takes a while to pass.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok(Err(err))
                }
            };
            if let Ok(Err(err)) = answered {
                tracing::debug!("a request for the metrics failed: {err}");
            }
        }
    }

    async fn answer(&mut self, mut stream: TcpStream) -> std::io::Result<()> {
        let mut request = Vec::new();
        while !request.windows(4).any(|end| end == b"\r\n\r\n") {
            let read = stream.read_buf(&mut request).await?;
            if read == 0 || request.len() > MAX_REQUEST {
                return Ok(());
            }
        }
        let line = request.split(|byte| *byte == b'\r').next();
        let line = String::from_utf8_lossy(line.unwrap_or_default());
        let mut words = line.split(' ');
        let (method, target) = (words.next(), words.next().unwrap_or_default());
        let path = target.split('?').next();
        let (status, body) = match (method, path) {
            (Some("GET"), Some("/metrics")) => match self.render() {
                Ok(text) => ("200 OK", text),
                Err(err) => {
                    tracing::warn!("the metrics could not be read: {err}");
                    ("500 Internal Server Error", format!("{err}\n"))
                }
            },
            (Some("GET"), _) => ("404 Not Found", "the metrics are in /metrics\n".into()),
            _ => ("405 Method Not Allowed", String::new()),
        };
        let head = format!(
            "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(head.as_bytes()).await?;
        stream.write_all(body.as_bytes()).await?;
        stream.shutdown().await
    }
}

/// Listens at `address`, before the daemon starts, so that an address in use
/// stops it.
pub(crate) async fn listen(address: SocketAddr) -> Result<TcpListener, Error> {
    let listener = TcpListener::bind(address).await;
    listener.map_err(|err| Error::Metrics(format!("{address}, {err}")))
}

/// The task that an instance such as `fetch[3]` belongs to, so that a long list
/// does not make a series per element.
pub(crate) fn without_instance(task: &str) -> &str {
    match task.split_once('[') {
        Some((mapped, _)) if task.ends_with(']') => mapped,
        _ => task,
    }
}

fn of_flow((project, flow): &FlowKey) -> String {
    format!(
        "project=\"{}\",flow=\"{}\"",
        escaped(project),
        escaped(flow)
    )
}

fn of_task(flow: &FlowKey, task: &str) -> String {
    format!("{},task=\"{}\"", of_flow(flow), escaped(task))
}

/// The value of a label.
fn escaped(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

impl Store {
    /// How many runs wait for each pool.
    fn waiting_by_pool(&self) -> Result<Vec<(String, u64)>, Error> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT pool, COUNT(*) FROM pool_waits WHERE seen_at > ?1 GROUP BY pool ORDER BY pool",
        )?;
        let since = now_ms() - crate::store::millis(crate::pool::TURN);
        let pools = stmt.query_map([since], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(pools.collect::<Result<_, _>>()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_histogram_counts_each_time_once() {
        let mut histogram = Histogram::default();
        for seconds in [0.05, 0.1, 0.2, 100_000.0] {
            histogram.add(seconds);
        }
        assert_eq!(histogram.counts[..3], [2, 1, 0]);
        assert_eq!(histogram.count, 4);
        assert_eq!(histogram.counts.iter().sum::<u64>(), 3);
    }

    #[test]
    fn labels_cannot_be_broken_by_a_name() {
        assert_eq!(escaped("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
        assert_eq!(without_instance("fetch[a[1]]"), "fetch");
        assert_eq!(without_instance("fetch"), "fetch");
    }
}
