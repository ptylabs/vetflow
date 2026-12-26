//! Runs as OpenTelemetry traces, sent to a collector once they end.
//!
//! The spans are made from the store and not while the tasks run, so a run that
//! several processes had in turn is still one trace. The queries name each column
//! they read, and none of them holds anything that a task received or returned.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use rustls::crypto::ring;
use serde_json::{Value, json};
use ureq::Agent;
use ureq::tls::{RootCerts, TlsConfig};

use crate::metrics::without_instance;
use crate::{Error, RunState, Secret, Store, TaskState};

/// How many spans go in one request, since collectors refuse large ones.
const BATCH: usize = 2_000;

/// How long a collector may take, unless `OTEL_EXPORTER_OTLP_TIMEOUT` says it.
const PATIENCE: Duration = Duration::from_secs(10);

/// The values that OTLP gives to these names.
const INTERNAL: u8 = 1;
const CLIENT: u8 = 3;
const FAILED: u8 = 2;

/// A collector that takes traces over HTTP.
#[derive(Debug)]
pub struct Collector {
    url: String,
    /// They often hold the key of the service.
    headers: Vec<(String, Secret)>,
    timeout: Duration,
    /// What describes this program in every trace.
    resource: Vec<Value>,
}

impl Collector {
    /// The one that the `OTEL_*` variables of the environment name, or `None` when
    /// they name none or turn the export off.
    pub fn from_env() -> Result<Option<Self>, Error> {
        Self::from_vars(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, Error> {
        let of_traces = |name: &str| {
            var(&format!("OTEL_EXPORTER_OTLP_TRACES_{name}"))
                .or_else(|| var(&format!("OTEL_EXPORTER_OTLP_{name}")))
        };
        let is_off = var("OTEL_SDK_DISABLED").is_some_and(|off| off.eq_ignore_ascii_case("true"))
            || var("OTEL_TRACES_EXPORTER").is_some_and(|exporter| exporter == "none");
        let url = var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| {
            let base = var("OTEL_EXPORTER_OTLP_ENDPOINT")?;
            Some(format!("{}/v1/traces", base.trim_end_matches('/')))
        });
        let Some(url) = url.filter(|_| !is_off) else {
            return Ok(None);
        };
        if of_traces("PROTOCOL").is_some_and(|protocol| protocol == "grpc") {
            return Err(Error::Telemetry(
                "traces go over HTTP and not over gRPC, whose endpoint is another one".into(),
            ));
        }
        let timeout = match of_traces("TIMEOUT") {
            None => PATIENCE,
            Some(ms) => Duration::from_millis(ms.parse().map_err(|_| {
                Error::Telemetry(format!("the timeout is in milliseconds, not {ms:?}"))
            })?),
        };
        let headers = pairs(&of_traces("HEADERS").unwrap_or_default())
            .map(|(name, value)| (name, Secret::new(value)))
            .collect();
        let mut described: Vec<_> =
            pairs(&var("OTEL_RESOURCE_ATTRIBUTES").unwrap_or_default()).collect();
        if let Some(name) = var("OTEL_SERVICE_NAME") {
            described.retain(|(key, _)| key != "service.name");
            described.push(("service.name".into(), name));
        } else if !described.iter().any(|(key, _)| key == "service.name") {
            described.push(("service.name".into(), "vetflow".into()));
        }
        Ok(Some(Self {
            url,
            headers,
            timeout,
            resource: described
                .into_iter()
                .map(|(key, value)| attribute(&key, value))
                .collect(),
        }))
    }

    /// Sends a run as a trace and says how many spans it has. Sending it again gives
    /// the same trace, with what has happened since.
    pub fn export(&self, store: &Store, run_id: &str) -> Result<usize, Error> {
        let spans = store.spans(run_id)?;
        self.send(&spans)?;
        Ok(spans.len())
    }

    /// Sends spans that [`Store::spans`] made, and waits until they arrive.
    pub(crate) fn send(&self, spans: &[Value]) -> Result<(), Error> {
        // The other provider, aws-lc, has post-quantum algorithms, but it is a C
        // library that would have to be built for each platform of the wheels.
        #[expect(deprecated)]
        let crypto = Arc::new(ring::default_provider());
        // The certificates that the machine trusts, so that a collector inside a
        // company works too.
        let tls = TlsConfig::builder()
            .root_certs(RootCerts::PlatformVerifier)
            .unversioned_rustls_crypto_provider(crypto)
            .build();
        let agent = Agent::config_builder()
            .timeout_global(Some(self.timeout))
            .tls_config(tls)
            .build()
            .new_agent();
        for batch in spans.chunks(BATCH) {
            let body = json!({ "resourceSpans": [{
                "resource": { "attributes": self.resource },
                "scopeSpans": [{
                    "scope": { "name": "vetflow", "version": env!("CARGO_PKG_VERSION") },
                    "spans": batch,
                }],
            }] });
            let mut request = agent
                .post(&self.url)
                .header("Content-Type", "application/json");
            for (name, value) in &self.headers {
                request = request.header(name, value.expose());
            }
            request
                .send(body.to_string())
                .map_err(|err| Error::Telemetry(format!("could not send the trace, {err}")))?;
        }
        Ok(())
    }
}

/// The `key=value` pairs of a variable, which are separated by commas and have
/// their values percent-encoded.
fn pairs(list: &str) -> impl Iterator<Item = (String, String)> {
    list.split(',').filter_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        Some((key.trim().to_string(), percent_decoded(value.trim())))
    })
}

fn percent_decoded(text: &str) -> String {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let [first, after @ ..] = rest {
        let coded = after.get(..2).filter(|_| *first == b'%');
        let decoded = coded
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        bytes.push(decoded.unwrap_or(*first));
        rest = if decoded.is_some() {
            &after[2..]
        } else {
            after
        };
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// What a span says about itself, before it has its place in a trace.
struct Span {
    /// Tells it apart from the others of its run.
    key: String,
    /// `None` for the one of the run.
    parent: Option<String>,
    name: String,
    kind: u8,
    /// Unix milliseconds.
    start: i64,
    end: i64,
    failed: bool,
    attributes: Vec<Value>,
}

/// The key of the span of the run.
const RUN: &str = "run";

fn attempt_key(task: &str, attempt: u32) -> String {
    format!("attempt {attempt} {task}")
}

impl Span {
    /// The ids come from the run and not from chance, so sending a run again gives
    /// the same trace.
    fn in_trace(self, run_id: &str, trace_id: &str) -> Value {
        let id_of = |key: &str| {
            let hash = blake3::hash(format!("{run_id} {key}").as_bytes());
            hash.to_hex()[..16].to_string()
        };
        let nanos = |ms: i64| format!("{ms}000000");
        json!({
            "traceId": trace_id,
            "spanId": id_of(&self.key),
            "parentSpanId": self.parent.map_or_else(String::new, |key| id_of(&key)),
            "name": self.name,
            "kind": self.kind,
            "startTimeUnixNano": nanos(self.start),
            "endTimeUnixNano": nanos(self.end),
            "attributes": self.attributes,
            "status": if self.failed { json!({ "code": FAILED }) } else { json!({}) },
        })
    }
}

fn attribute(key: &str, value: impl Into<Value>) -> Value {
    let value = match value.into() {
        Value::Bool(yes) => json!({ "boolValue": yes }),
        // Whole numbers of 64 bits are text in the JSON of OTLP.
        Value::Number(n) if n.is_i64() || n.is_u64() => json!({ "intValue": n.to_string() }),
        Value::Number(n) => json!({ "doubleValue": n }),
        Value::String(text) => json!({ "stringValue": text }),
        other => json!({ "stringValue": other.to_string() }),
    };
    json!({ "key": key, "value": value })
}

impl Store {
    /// The span of a run and, inside it, those of its attempts, with the verdicts and
    /// the steps of each one. Attempts that have not ended are left out.
    pub(crate) fn spans(&self, run_id: &str) -> Result<Vec<Value>, Error> {
        let info = self.run_info(run_id)?;
        let state = self.run_state(run_id)?;
        let (start, end): (i64, i64) = self.conn.query_row(
            "SELECT created_at, COALESCE((SELECT MAX(at) FROM transitions
             WHERE run_id = id), created_at) FROM runs WHERE id = ?1",
            [run_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let mut attributes = vec![
            attribute("vetflow.run.id", run_id),
            attribute("vetflow.project", info.project),
            attribute("vetflow.flow", info.flow.clone()),
        ];
        attributes.extend(state.map(|state| attribute("vetflow.run.state", state.as_str())));
        attributes.extend(info.replay.map(|it| attribute("vetflow.replay_of", it.run)));
        let mut spans = vec![Span {
            key: RUN.into(),
            parent: None,
            name: info.flow,
            kind: INTERNAL,
            start,
            end,
            failed: state == Some(RunState::Failed),
            attributes,
        }];
        self.attempt_spans(run_id, &mut spans)?;
        self.verdict_spans(run_id, &mut spans)?;
        self.step_spans(run_id, &mut spans)?;
        let id: ulid::Ulid = run_id
            .parse()
            .map_err(|_| Error::Corrupt(format!("the run id {run_id}")))?;
        let trace_id = format!("{:032x}", u128::from(id));
        Ok(spans
            .into_iter()
            .map(|span| span.in_trace(run_id, &trace_id))
            .collect())
    }

    fn attempt_spans(&self, run_id: &str, spans: &mut Vec<Span>) -> Result<(), Error> {
        let mut stmt = self.conn.prepare(
            "SELECT task, attempt, state, at FROM transitions
             WHERE run_id = ?1 AND task IS NOT NULL ORDER BY seq",
        )?;
        let mut rows = stmt.query([run_id])?;
        // Since when each task runs, and which attempt it is.
        let mut running: HashMap<String, (u32, i64)> = HashMap::new();
        while let Some(row) = rows.next()? {
            let (task, attempt): (String, u32) = (row.get(0)?, row.get(1)?);
            let state: TaskState = row.get::<_, String>(2)?.parse().map_err(Error::Corrupt)?;
            let at: i64 = row.get(3)?;
            if state == TaskState::Running {
                running.insert(task, (attempt, at));
                continue;
            }
            let started = running.remove(&task);
            // An output from the cache goes straight from pending to done.
            let cached = started.is_none() && attempt == 0 && state == TaskState::Done;
            let (attempt, start) = match started {
                Some(started) => started,
                None if cached => (attempt, at),
                None => continue,
            };
            // One that is tried again goes back to pending.
            let failed = matches!(state, TaskState::Failed | TaskState::Pending);
            let how = if failed { TaskState::Failed } else { state };
            spans.push(Span {
                key: attempt_key(&task, attempt),
                parent: Some(RUN.into()),
                name: without_instance(&task).into(),
                kind: INTERNAL,
                start,
                end: at,
                failed,
                attributes: vec![
                    attribute("vetflow.attempt", attempt),
                    attribute("vetflow.attempt.state", how.as_str()),
                    attribute("vetflow.cached", cached),
                    attribute("vetflow.task", task),
                ],
            });
        }
        Ok(())
    }

    fn verdict_spans(&self, run_id: &str, spans: &mut Vec<Span>) -> Result<(), Error> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, task, attempt, verifier, passed, took_ms, at FROM verdicts
             WHERE run_id = ?1 ORDER BY seq",
        )?;
        let mut rows = stmt.query([run_id])?;
        while let Some(row) = rows.next()? {
            let (seq, task, attempt): (i64, String, u32) = (row.get(0)?, row.get(1)?, row.get(2)?);
            let passed: bool = row.get(4)?;
            let (took_ms, end): (i64, i64) = (row.get(5)?, row.get(6)?);
            spans.push(Span {
                key: format!("verdict {seq}"),
                parent: Some(attempt_key(&task, attempt)),
                name: row.get(3)?,
                kind: INTERNAL,
                start: end - took_ms,
                end,
                failed: !passed,
                attributes: vec![
                    attribute("vetflow.task", task),
                    attribute("vetflow.verdict.passed", passed),
                ],
            });
        }
        Ok(())
    }

    fn step_spans(&self, run_id: &str, spans: &mut Vec<Span>) -> Result<(), Error> {
        let mut stmt = self.conn.prepare(
            "SELECT seq, task, attempt, name, answer IS NULL, started_at, took_ms,
                    input_tokens, output_tokens, cost
             FROM steps WHERE run_id = ?1 ORDER BY seq",
        )?;
        let mut rows = stmt.query([run_id])?;
        while let Some(row) = rows.next()? {
            let (seq, task, attempt): (i64, String, u32) = (row.get(0)?, row.get(1)?, row.get(2)?);
            let (start, took_ms): (i64, i64) = (row.get(5)?, row.get(6)?);
            let tokens_in: Option<u32> = row.get(7)?;
            let tokens_out: Option<u32> = row.get(8)?;
            let cost: Option<f64> = row.get(9)?;
            let parent = attempt_key(&task, attempt);
            let mut attributes = vec![attribute("vetflow.task", task)];
            attributes.extend(tokens_in.map(|n| attribute("gen_ai.usage.input_tokens", n)));
            attributes.extend(tokens_out.map(|n| attribute("gen_ai.usage.output_tokens", n)));
            attributes.extend(cost.map(|cost| attribute("vetflow.cost", cost)));
            spans.push(Span {
                key: format!("step {seq}"),
                parent: Some(parent),
                name: row.get(3)?,
                kind: CLIENT,
                start,
                end: start + took_ms,
                failed: row.get(4)?,
                attributes,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::thread::JoinHandle;

    use super::*;
    use crate::{Engine, Flow, OnReject, Pool, Task, TaskError, Usage, Verdict};

    /// Answers one request with `status` and gives back its head and its body.
    fn collector(status: &'static str) -> (String, JoinHandle<(String, Value)>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let answering = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                reader.read_line(&mut head).unwrap();
            }
            let head = head.to_lowercase();
            let length = head.split("content-length: ").nth(1).unwrap();
            let length = length.split("\r\n").next().unwrap().parse().unwrap();
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            let answer = format!("HTTP/1.1 {status}\r\ncontent-length: 2\r\n\r\n{{}}");
            stream.write_all(answer.as_bytes()).unwrap();
            (head, serde_json::from_slice(&body).unwrap())
        });
        (address, answering)
    }

    fn with_vars(vars: &[(&str, &str)]) -> Result<Option<Collector>, Error> {
        let var = |name: &str| {
            let found = vars.iter().find(|(key, _)| *key == name);
            found.map(|(_, value)| value.to_string())
        };
        Collector::from_vars(var)
    }

    /// The value of an attribute, without the type that OTLP puts around it.
    fn of<'a>(thing: &'a Value, key: &str) -> Option<&'a Value> {
        let attributes = thing["attributes"].as_array().unwrap();
        let found = attributes.iter().find(|a| a["key"] == key)?;
        found["value"].as_object().unwrap().values().next()
    }

    #[tokio::test]
    async fn a_run_is_a_trace_with_its_attempts_and_nothing_that_they_handled() {
        let path =
            std::env::temp_dir().join(format!("vetflow-trace-{}.db", ulid::Ulid::generate()));
        let draft = Task::new("draft", |ctx| async move {
            ctx.logger().log("a private line");
            let answer = ctx.step("ask", "a private request", async |step| {
                step.record_usage(Usage {
                    input_tokens: 40,
                    output_tokens: 2,
                    cost: Some(0.5),
                });
                Ok("a private answer".to_string())
            });
            let answer = answer.await?;
            match ctx.attempt {
                1 => Err(TaskError::msg("a private reason")),
                _ => Ok(json!(answer)),
            }
        })
        .retries(1)
        .verify("tone", |check| async move {
            Ok(match check.attempt {
                2 => Verdict::Reject("private feedback".into()),
                _ => Verdict::Pass,
            })
        })
        .on_reject(OnReject::Retry(1));
        let load = Task::new("load", |_| async {
            Err(TaskError::msg("a private reason"))
        })
        .after(["draft"])
        .pool(Pool::new("db", 1));
        let flow = Flow::new("news").in_project("press").task(draft).task(load);
        let params = json!({ "who": "a private param" });
        let report = Engine::new(&path).run(&flow, params).await.unwrap();

        let store = Store::open(&path).unwrap();
        let (address, answering) = collector("200 OK");
        let collector = with_vars(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", &address),
            ("OTEL_EXPORTER_OTLP_HEADERS", "x-api-key=a%20key, other=1"),
            ("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=test"),
        ]);
        let collector = collector.unwrap().unwrap();
        assert!(!format!("{collector:?}").contains("a key"));
        assert_eq!(collector.export(&store, &report.run_id).unwrap(), 9);
        let (head, body) = answering.join().unwrap();
        for suffix in ["", "-wal", "-shm", ".key"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }

        assert!(head.starts_with("post /v1/traces "), "{head}");
        assert!(head.contains("x-api-key: a key\r\n"), "{head}");
        assert!(!body.to_string().contains("private"), "{body}");
        let sent = &body["resourceSpans"][0];
        assert_eq!(of(&sent["resource"], "service.name").unwrap(), "vetflow");
        let environment = of(&sent["resource"], "deployment.environment");
        assert_eq!(environment.unwrap(), "test");

        let spans = sent["scopeSpans"][0]["spans"].as_array().unwrap();
        let run = &spans[0];
        assert_eq!(
            (&run["name"], &run["parentSpanId"]),
            (&"news".into(), &"".into())
        );
        assert_eq!(run["status"]["code"], FAILED);
        assert_eq!(of(run, "vetflow.run.state").unwrap(), "failed");
        assert_eq!(run["traceId"].as_str().unwrap().len(), 32);
        assert!(spans.iter().all(|span| span["traceId"] == run["traceId"]));

        let attempts: Vec<_> = spans
            .iter()
            .filter(|span| span["parentSpanId"] == run["spanId"])
            .collect();
        let states: Vec<_> = attempts
            .iter()
            .map(|span| {
                let attempt = of(span, "vetflow.attempt").unwrap().as_str().unwrap();
                let state = of(span, "vetflow.attempt.state").unwrap().as_str().unwrap();
                (span["name"].as_str().unwrap(), attempt, state)
            })
            .collect();
        assert_eq!(
            states,
            [
                ("draft", "1", "failed"),
                ("draft", "2", "done"),
                ("draft", "3", "done"),
                ("load", "1", "failed"),
            ]
        );
        let inside = |attempt: &Value| -> Vec<(String, bool)> {
            spans
                .iter()
                .filter(|span| span["parentSpanId"] == attempt["spanId"])
                .map(|span| {
                    (
                        span["name"].as_str().unwrap().into(),
                        span["status"] == json!({ "code": FAILED }),
                    )
                })
                .collect()
        };
        assert_eq!(inside(attempts[0]), [("ask".into(), false)]);
        assert_eq!(inside(attempts[1]), [("tone".into(), true)]);
        // A rejected output is made again with new calls.
        let third = inside(attempts[2]);
        assert_eq!(third, [("tone".into(), false), ("ask".into(), false)]);
        let step = spans.iter().find(|span| span["name"] == "ask").unwrap();
        assert_eq!(of(step, "gen_ai.usage.input_tokens").unwrap(), "40");
        assert_eq!(of(step, "vetflow.cost").unwrap(), 0.5);
    }

    #[test]
    fn a_collector_that_refuses_or_is_not_there_is_an_error() {
        let (address, answering) = collector("401 Unauthorized");
        let send = || {
            let vars = [("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", address.as_str())];
            with_vars(&vars).unwrap().unwrap().send(&[json!({})])
        };
        let refused = send().unwrap_err().to_string();
        assert!(refused.contains("401"), "{refused}");
        assert!(answering.join().unwrap().0.starts_with("post / "));
        let gone = send().unwrap_err().to_string();
        assert!(gone.starts_with("OpenTelemetry: could not send"), "{gone}");
    }

    #[test]
    fn a_server_that_does_not_speak_tls_is_an_error_and_not_a_panic() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("https://{}", listener.local_addr().unwrap());
        let answering = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.write_all(b"HTTP/1.1 200 OK\r\n\r\n").unwrap();
        });
        let vars = [("OTEL_EXPORTER_OTLP_ENDPOINT", address.as_str())];
        let refused = with_vars(&vars).unwrap().unwrap().send(&[json!({})]);
        assert!(matches!(refused, Err(Error::Telemetry(_))), "{refused:?}");
        answering.join().unwrap();
    }

    #[test]
    fn nothing_is_sent_unless_the_environment_asks_for_it() {
        let endpoint = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318/");
        for off in [
            vec![],
            vec![endpoint, ("OTEL_SDK_DISABLED", "true")],
            vec![endpoint, ("OTEL_TRACES_EXPORTER", "none")],
        ] {
            assert!(with_vars(&off).unwrap().is_none(), "{off:?}");
        }
        let collector = with_vars(&[
            endpoint,
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "1500"),
            ("OTEL_RESOURCE_ATTRIBUTES", "service.name=other"),
            ("OTEL_SERVICE_NAME", "ma%C3%B1ana 100%"),
        ]);
        let collector = collector.unwrap().unwrap();
        assert_eq!(collector.url, "http://localhost:4318/v1/traces");
        assert_eq!(collector.timeout, Duration::from_millis(1_500));
        let name = json!({ "resource": { "attributes": collector.resource } });
        assert_eq!(
            of(&name["resource"], "service.name").unwrap(),
            "ma%C3%B1ana 100%"
        );
        assert_eq!(
            percent_decoded("ma%C3%B1ana 100% %zz %"),
            "mañana 100% %zz %"
        );

        for (name, value) in [
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "10s"),
        ] {
            let refused = with_vars(&[endpoint, (name, value)]);
            assert!(matches!(refused, Err(Error::Telemetry(_))), "{refused:?}");
        }
    }
}
