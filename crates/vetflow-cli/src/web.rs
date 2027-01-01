//! `vetflow ui`, a web page with the runs, their tasks and what happened in them.
//! It only reads, and builds each page from the store when it is asked for.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use vetflow_core::{RunFilter, RunState, Store};

use crate::graph::{self, Node};
use crate::status::Problem;
use crate::task::{Shown, TaskDetail};
use crate::timeline::{self, Attempt};
use crate::view::TaskRow;
use crate::{Result, logs, now_ms, output, status, unreadable, view};

/// The longest request that is read, and for how long.
const MAX_REQUEST: usize = 16 * 1024;
const PATIENCE: Duration = Duration::from_secs(5);

const LISTED_RUNS: u32 = 200;

const STATES: [RunState; 7] = [
    RunState::Running,
    RunState::Paused,
    RunState::Waiting,
    RunState::Stuck,
    RunState::Succeeded,
    RunState::Failed,
    RunState::Cancelled,
];

/// The page runs only its own script and nothing may be loaded into it, so what
/// a task wrote can never act on it.
const HEADERS: &str = "Content-Security-Policy: default-src 'none'; style-src 'self'; \
    script-src 'self'; connect-src 'self'; form-action 'self'; base-uri 'none'; \
    frame-ancestors 'none'\r\n\
    X-Content-Type-Options: nosniff\r\n\
    Referrer-Policy: no-referrer\r\n\
    Cache-Control: no-store\r\n\
    Connection: close\r\n";

/// Serves the page on `port` of this machine until the process is stopped.
pub fn serve(store: Store, port: u16) -> Result {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).map_err(|err| {
        format!("cannot listen on port {port}: {err}. `--port` takes another one")
    })?;
    let port = listener.local_addr()?.port();
    let site = Arc::new(Site {
        store: Mutex::new(store),
        cookie: format!("vetflow-{port}"),
        key: random_key()?,
    });
    println!("http://127.0.0.1:{port}/?key={}", site.key);
    println!("only this machine can open it, and only with that key. ctrl-c stops it");
    listen(&listener, &site);
    Ok(())
}

/// Answers every browser on a thread of its own, since they open connections that
/// they may never use.
fn listen(listener: &TcpListener, site: &Arc<Site>) {
    for client in listener.incoming() {
        // One that gives up while it connects is no reason to stop.
        let Ok(client) = client else { continue };
        let site = Arc::clone(site);
        thread::spawn(move || {
            // Nobody is left to tell when the browser has gone away.
            let _ = site.answer(client);
        });
    }
}

/// A key nobody can guess, so that other users of this machine, who reach the port
/// too, do not read the runs.
fn random_key() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|err| format!("no random key: {err}"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

struct Site {
    store: Mutex<Store>,
    /// Keeps the key in the browser. Its name has the port, since a browser sends
    /// the cookies of a machine to all its ports.
    cookie: String,
    key: String,
}

/// Why a page cannot be shown.
struct Failure {
    status: &'static str,
    why: String,
}

impl Failure {
    fn missing(why: impl ToString) -> Failure {
        Failure {
            status: "404 Not Found",
            why: why.to_string(),
        }
    }
}

impl<E: ToString> From<E> for Failure {
    fn from(error: E) -> Self {
        Failure {
            status: "500 Internal Server Error",
            why: error.to_string(),
        }
    }
}

impl Site {
    fn answer(&self, mut client: TcpStream) -> std::io::Result<()> {
        client.set_read_timeout(Some(PATIENCE))?;
        client.set_write_timeout(Some(PATIENCE))?;
        let Some(request) = read_request(&mut client) else {
            return Ok(());
        };
        client.write_all(self.respond(&request).as_bytes())
    }

    /// The whole answer to `request`, headers included.
    fn respond(&self, request: &str) -> String {
        let mut words = request.split_ascii_whitespace();
        let (Some(method), Some(target)) = (words.next(), words.next()) else {
            return html("400 Bad Request", "", &notice("this is not a request"));
        };
        if method != "GET" {
            let why = notice("the page only reads");
            return html("405 Method Not Allowed", "Allow: GET\r\n", &why);
        }
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let query = parse_query(query);
        if query.get("key") == Some(&self.key) {
            // Off the address bar and the history of the browser.
            let headers = format!(
                "Location: {path}\r\nSet-Cookie: {}={}; Path=/; HttpOnly; SameSite=Strict\r\n",
                self.cookie, self.key
            );
            return html("303 See Other", &headers, "");
        }
        if !self.knows(request) {
            let why = "open the address that `vetflow ui` printed, which has the key";
            return html("403 Forbidden", "", &notice(why));
        }
        match path {
            "/page.css" => return respond("200 OK", "text/css", "", include_str!("web/page.css")),
            "/page.js" => {
                let script = include_str!("web/page.js");
                return respond("200 OK", "text/javascript", "", script);
            }
            _ => {}
        }
        match self.page(path, &query) {
            Ok(page) => html("200 OK", "", &page),
            Err(failure) => html(failure.status, "", &notice(&failure.why)),
        }
    }

    /// Whether the browser sent the cookie with the key.
    fn knows(&self, request: &str) -> bool {
        let expected = format!("{}={}", self.cookie, self.key);
        request
            .lines()
            .filter_map(|line| line.split_once(':'))
            .filter(|(name, _)| name.eq_ignore_ascii_case("cookie"))
            .flat_map(|(_, cookies)| cookies.split(';'))
            .any(|cookie| cookie.trim() == expected)
    }

    fn page(
        &self,
        path: &str,
        query: &HashMap<String, String>,
    ) -> std::result::Result<String, Failure> {
        // A page that panicked only read, so the store is as good as before.
        let store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
        match path {
            "/" => return Ok(status_page(&store)?),
            "/runs" => return Ok(runs(&store, query)?),
            _ => {}
        }
        let Some(rest) = path.strip_prefix("/runs/") else {
            return Err(Failure::missing("there is no such page"));
        };
        let (run, task) = match rest.split_once('/') {
            Some((run, task)) => (run, Some(decode(task))),
            None => (rest, None),
        };
        let run = store.resolve_run(run).map_err(Failure::missing)?;
        match task {
            Some(task) => task_page(&store, &run, &task),
            None => Ok(run_page(&store, &run, query.contains_key("all"))?),
        }
    }
}

/// The request up to the empty line that ends it.
fn read_request(client: &mut TcpStream) -> Option<String> {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let mut part = [0; 1024];
        let read = client.read(&mut part).ok()?;
        request.extend_from_slice(&part[..read]);
        if read == 0 || request.len() > MAX_REQUEST {
            return None;
        }
    }
    String::from_utf8(request).ok()
}

fn html(status: &str, headers: &str, page: &str) -> String {
    respond(status, "text/html", headers, page)
}

fn respond(status: &str, kind: &str, headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: {kind}; charset=utf-8\r\nContent-Length: {}\r\n{HEADERS}{headers}\r\n{body}",
        body.len()
    )
}

/// How every flow is doing today.
fn status_page(store: &Store) -> Result<String> {
    let status = store.status(status::today()?)?;
    let now = now_ms();
    let mut rows = Vec::new();
    for flow in &status.flows {
        let last = flow.last_run.as_ref();
        let runs = format!(
            "/runs?project={}&flow={}",
            encode(&flow.project),
            encode(&flow.flow)
        );
        let problems = status::problems(store, flow)?;
        let problems: Vec<String> = problems.iter().map(problem).collect();
        rows.push(vec![
            link(&runs, &format!("{}/{}", flow.project, flow.flow)),
            colored(&output::or_dash(status::last_state(flow))),
            output::or_dash(last.map(|run| {
                let started = output::moment(run.created_at, now);
                link(&format!("/runs/{}", run.id), &started)
            })),
            output::or_dash(status::runs_of(flow)),
            output::or_dash(status::next_run(flow).map(|at| output::moment(at, now))),
            problems.concat(),
        ]);
    }
    let headers = ["Flow", "Last run", "Started", "Today", "Next", "Attention"];
    let listed = match rows.len() {
        0 => "<p>No flow has run today.</p>".to_owned(),
        _ => table(&headers, &rows),
    };
    let summary = paragraph(&status::summary(&status));
    let idle = match status.idle_flows {
        0 => String::new(),
        n => format!("<p class=\"quiet\">Flows that have not run today: {n}.</p>"),
    };
    let body = format!("{summary}{listed}{idle}");
    Ok(document("Status", "<h1>Today</h1>", &body))
}

fn problem(problem: &Problem) -> String {
    let text = escape(&problem.text);
    match &problem.run {
        Some(run) => {
            let run = link(&format!("/runs/{run}"), output::short(run));
            format!("<p>{run} {text}</p>")
        }
        None => format!("<p>{text}</p>"),
    }
}

fn runs(store: &Store, query: &HashMap<String, String>) -> Result<String> {
    let given = |name: &str| {
        let text = query.get(name)?.trim();
        (!text.is_empty()).then_some(text)
    };
    let state = given("state").and_then(|state| state.parse::<RunState>().ok());
    let filter = RunFilter::default()
        .project(given("project"))
        .flow(given("flow"))
        .state(state);
    let runs = store.runs(LISTED_RUNS, filter)?;
    let rows: Vec<Vec<String>> = runs
        .iter()
        .map(|run| {
            let state = run.state.map(|state| state.to_string());
            vec![
                link(&format!("/runs/{}", run.id), output::short(&run.id)),
                escape(&run.project),
                escape(&run.flow),
                colored(&view::run_state(state, run.tolerated_failures)),
                escape(&output::time(run.created_at)),
            ]
        })
        .collect();
    let listed = match rows.len() {
        0 => "<p>There are no runs like that.</p>".to_owned(),
        _ => table(&["Run", "Project", "Flow", "State", "Started"], &rows),
    };
    let note = match rows.len() == LISTED_RUNS as usize {
        true => format!("<p class=\"quiet\">These are the newest {LISTED_RUNS}.</p>"),
        false => String::new(),
    };
    let options = STATES.map(|option| {
        let selected = if state == Some(option) {
            " selected"
        } else {
            ""
        };
        format!("<option{selected}>{option}</option>")
    });
    let field = |name: &str, title: &str| {
        let value = escape(given(name).unwrap_or_default());
        format!("<label>{title}<input name=\"{name}\" value=\"{value}\"></label>")
    };
    let form = format!(
        "<form>{}{}<label>State<select name=\"state\"><option value=\"\">any</option>{}</select></label><button>Filter</button></form>",
        field("project", "Project"),
        field("flow", "Flow"),
        options.concat(),
    );
    let above = format!("<h1>Runs</h1>{form}");
    Ok(document("Runs", &above, &format!("{listed}{note}")))
}

fn run_page(store: &Store, run_id: &str, all: bool) -> Result<String> {
    let now = now_ms();
    let info = store.run_info(run_id)?;
    let content = store.content(run_id)?;
    let history = store.history(run_id)?;
    let usage = store.step_usage(run_id)?;
    let run = view::run(&history, now);
    let (start, end) = timeline::span(&history, now);

    let tasks = view::tasks(&history, now);
    let nodes = nodes(run_id, &tasks);
    let graph = graph::draw(&nodes, &store.dependencies(run_id)?);
    let every_task = tasks.len();
    let tasks = if all { tasks } else { view::fold(tasks) };
    let hidden = every_task - tasks.len();
    let mut attempts = timeline::attempts(&history);
    let more: Vec<(String, String)> = tasks
        .iter()
        .map(|task| {
            let attempts = attempts.remove(task.task.as_str()).unwrap_or_default();
            let told = !matches!(task.state.as_str(), "done" | "verified");
            let reason = task.reason.as_deref().filter(|_| told).unwrap_or_default();
            (bars(&attempts, start, end), escape(reason))
        })
        .collect();
    let (mut headers, rows) = view::task_table(tasks, &usage);
    headers.extend(["WHEN", "REASON"]);
    let rows: Vec<Vec<String>> = rows
        .into_iter()
        .zip(more)
        .map(|(cells, (bars, reason))| {
            let mut row = cells_of(&headers, &cells);
            row[0] = link(&task_address(run_id, &cells[0]), &cells[0]);
            row.extend([bars, reason]);
            row
        })
        .collect();

    let mut body = format!(
        "<h1>{}</h1><p>{}, {}, started {}</p><p class=\"quiet\">{} {run_id}</p>",
        escape(&info.flow),
        colored(&view::run_state(run.state, run.tolerated_failures)),
        output::or_dash(run.duration_ms.map(output::duration)),
        output::or_dash(run.started_at.map(output::time)),
        escape(&info.project),
    );
    if let Some(replay) = &info.replay {
        body += &paragraph(&crate::replay_note(replay));
    }
    if let Some(pulled) = &info.pulled {
        body += &paragraph(&crate::pulled_note(pulled)?);
    }
    if let Some(why) = &run.stuck_because {
        body += &paragraph(&crate::stuck_note(why));
    }
    if let Some(why) = unreadable(&content) {
        body += &paragraph(&why);
    }
    if let Some(graph) = graph {
        body += &format!("<div class=\"wide\">{graph}</div>");
    }
    body += &format!("<h2>Tasks</h2>{}", table(&headers, &rows));
    if hidden > 0 {
        body += &format!(
            "<p>{hidden} that succeeded or have not started are not listed. {}</p>",
            link(&format!("/runs/{run_id}?all"), "List them all"),
        );
    }
    if unreadable(&content).is_none() {
        let params = serde_json::to_string_pretty(&store.params(run_id)?)?;
        body += &format!("<h2>Params</h2><pre>{}</pre>", escape(&params));
    }
    Ok(document(&info.flow, &link("/", "All runs"), &body))
}

fn task_address(run_id: &str, task: &str) -> String {
    format!("/runs/{run_id}/{}", encode(task))
}

/// The tasks of the graph, which are those that the flow itself declares. The
/// instances of a task and the tasks of a flow inside it are only in the table.
fn nodes(run_id: &str, tasks: &[TaskRow]) -> Vec<Node> {
    let names: HashSet<&str> = tasks.iter().map(|task| task.task.as_str()).collect();
    let is_inside = |name: &str| {
        let mut slashes = name.match_indices('/');
        slashes.any(|(at, _)| names.contains(&name[..at]))
    };
    let declared = tasks
        .iter()
        .filter(|task| task.instance_of.is_none() && !is_inside(&task.task));
    declared
        .map(|task| Node {
            task: task.task.clone(),
            name: escape(&task.task),
            address: task_address(run_id, &task.task),
            state: escape(&task.state),
        })
        .collect()
}

fn task_page(store: &Store, run_id: &str, name: &str) -> std::result::Result<String, Failure> {
    let detail = TaskDetail::read(store, run_id, name).map_err(Failure::missing)?;
    let summary = detail.summary().replace("  ", ", ");
    let mut body = format!("<h1>{}</h1><p>{}</p>", escape(name), colored(&summary));
    for note in detail.notes() {
        body += &paragraph(&note);
    }
    for (title, shown) in detail.sections()? {
        let shown = match shown {
            Shown::Table(headers, rows) => {
                let rows: Vec<_> = rows.iter().map(|row| cells_of(&headers, row)).collect();
                table(&headers, &rows)
            }
            Shown::Json(value) => format!("<pre>{}</pre>", escape(&value)),
        };
        body += &format!("<h2>{}</h2>{shown}", capitalized(title));
    }
    let log = logs::text(store, run_id, name)?;
    if !log.is_empty() {
        body += &format!("<h2>Log</h2><pre>{}</pre>", escape(&log));
    }
    let run = link(
        &format!("/runs/{run_id}"),
        &format!("Run {}", output::short(run_id)),
    );
    let above = format!("{}, {run}", link("/", "All runs"));
    Ok(document(name, &above, &body))
}

/// The attempts of a task over the time of its run.
fn bars(attempts: &[Attempt], start: i64, end: i64) -> String {
    let total = (end - start).max(1) as f64;
    let percent = |time: i64| time.max(0) as f64 * 100.0 / total;
    let mut bars = String::new();
    for attempt in attempts {
        let ended_at = attempt.ended_at.unwrap_or(end);
        let took = ended_at - attempt.started_at;
        let ended_as = match (attempt.ended_at, attempt.went_well()) {
            (None, _) => "running",
            (_, true) => "done",
            (_, false) => "failed",
        };
        // One too short to see still gets a line.
        bars += &format!(
            "<rect class=\"{ended_as}\" x=\"{:.2}%\" y=\"4\" height=\"12\" width=\"{:.2}%\"><title>{ended_as}, {}</title></rect>",
            percent(attempt.started_at - start).min(99.5),
            percent(took).max(0.5),
            output::duration(took),
        );
    }
    format!("<svg role=\"img\" aria-label=\"when it ran\">{bars}</svg>")
}

/// A page whose `body` is kept up to date and `above` is not, so that nobody loses
/// what they type in a form.
fn document(title: &str, above: &str, body: &str) -> String {
    format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width\"><title>{}, vetflow</title>\
         <link rel=\"stylesheet\" href=\"/page.css\"><script src=\"/page.js\" defer></script></head>\
         <body><nav><a href=\"/\">Status</a> <a href=\"/runs\">Runs</a></nav><header>{above}</header><main>{body}</main></body></html>",
        escape(title)
    )
}

/// A page that only says something.
fn notice(text: &str) -> String {
    format!(
        "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><title>vetflow</title><p>{}</p></html>",
        escape(text)
    )
}

/// A table whose cells are HTML already.
fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let headers = headers.iter();
    let headers: String = headers
        .map(|header| format!("<th scope=\"col\">{}</th>", capitalized(header)))
        .collect();
    let rows = rows.iter().map(|row| {
        let cells: String = row.iter().map(|cell| format!("<td>{cell}</td>")).collect();
        format!("<tr>{cells}</tr>")
    });
    let rows: String = rows.collect();
    format!(
        "<div class=\"wide\"><table><thead><tr>{headers}</tr></thead><tbody>{rows}</tbody></table></div>"
    )
}

/// The cells of a row as HTML, with the states in their colour.
fn cells_of(headers: &[&str], cells: &[String]) -> Vec<String> {
    let cell = |(header, cell): (&&str, &String)| match *header {
        "STATE" => colored(cell),
        _ => escape(cell),
    };
    headers.iter().zip(cells).map(cell).collect()
}

/// `text` in the colour of the state it starts with.
fn colored(text: &str) -> String {
    let state = text.split([' ', ',']).next().unwrap_or_default();
    format!("<span class=\"{}\">{}</span>", escape(state), escape(text))
}

fn paragraph(text: &str) -> String {
    format!("<p>{}</p>", escape(text))
}

fn link(to: &str, text: &str) -> String {
    format!("<a href=\"{}\">{}</a>", escape(to), escape(text))
}

/// `STATE` and `state` as `State`.
fn capitalized(text: &str) -> String {
    let text = text.to_lowercase();
    let mut letters = text.chars();
    let first = letters.next().into_iter().flat_map(char::to_uppercase);
    first.chain(letters).collect()
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

/// Writes `text` so that it is one step of a path.
fn encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' => out.push(byte.into()),
            _ => out += &format!("%{byte:02X}"),
        }
    }
    out
}

/// Reads what [`encode`] wrote.
fn decode(text: &str) -> String {
    let mut bytes = Vec::new();
    let mut rest = text.as_bytes();
    while let Some((&first, after)) = rest.split_first() {
        let code = after
            .get(..2)
            .filter(|_| first == b'%')
            .and_then(|code| std::str::from_utf8(code).ok())
            .and_then(|code| u8::from_str_radix(code, 16).ok());
        bytes.push(code.unwrap_or(first));
        rest = if code.is_some() { &after[2..] } else { after };
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// The names and values of a form.
fn parse_query(query: &str) -> HashMap<String, String> {
    let fields = query.split('&').filter(|field| !field.is_empty());
    let field = |field: &str| {
        let (name, value) = field.split_once('=').unwrap_or((field, ""));
        (decode(name), decode(&value.replace('+', " ")))
    };
    fields.map(field).collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use vetflow_core::remote::Identity;
    use vetflow_core::{
        CancellationToken, Control, Daemon, Engine, Flow, Signers, Task, TaskError,
    };

    use super::*;

    const KEY: &str = "0123456789abcdef";

    fn site(folder: &tempfile::TempDir) -> Site {
        Site {
            store: Mutex::new(Store::open(folder.path().join("store.db")).unwrap()),
            cookie: "vetflow-8400".into(),
            key: KEY.into(),
        }
    }

    /// The answer to a browser that has the key.
    fn get(site: &Site, target: &str) -> String {
        site.respond(&format!(
            "GET {target} HTTP/1.1\r\nHost: 127.0.0.1\r\nCookie: other=1; vetflow-8400={KEY}\r\n\r\n"
        ))
    }

    /// Runs one task, which asks for `control` over its own run first.
    async fn run(folder: &tempfile::TempDir, name: &str, control: Option<Control>) -> String {
        let path = folder.path().join("store.db");
        let asking = path.clone();
        let task = Task::new("work", move |ctx| {
            let path = asking.clone();
            async move {
                ctx.log("<b>started</b>");
                if let Some(control) = control {
                    let mut store = Store::open(path)?;
                    store.request(&ctx.run_id, control, None, "tester", None)?;
                }
                Ok(json!({ "top": ctx.params["top"] }))
            }
        });
        let flow = Flow::new(name)
            .task(task)
            .task(Task::new("after", |_| async { Ok(json!(1)) }).after(["work"]));
        let run = Engine::new(path).run(&flow, json!({"top": "<3"})).await;
        run.unwrap().run_id
    }

    #[test]
    fn nobody_reads_it_without_the_key() {
        let folder = tempfile::tempdir().unwrap();
        let site = site(&folder);
        for cookie in [
            "",
            "Cookie: vetflow-8400=wrong\r\n",
            "Cookie: vetflow-1=0123456789abcdef\r\n",
        ] {
            for path in ["/", "/?key=wrong", "/runs/01", "/page.js"] {
                let answer = site.respond(&format!("GET {path} HTTP/1.1\r\n{cookie}\r\n"));
                assert!(
                    answer.starts_with("HTTP/1.1 403 "),
                    "{path} {cookie} {answer}"
                );
            }
        }
        // The address that is printed leaves the key in a cookie.
        let answer = site.respond(&format!("GET /?key={KEY} HTTP/1.1\r\n\r\n"));
        assert!(answer.starts_with("HTTP/1.1 303 "), "{answer}");
        assert!(answer.contains("\r\nLocation: /\r\n"), "{answer}");
        assert!(answer.contains(&format!(
            "\r\nSet-Cookie: vetflow-8400={KEY}; Path=/; HttpOnly"
        )));
        assert!(get(&site, "/").starts_with("HTTP/1.1 200 "));
        assert!(get(&site, "/page.css").contains("Content-Type: text/css"));
        let written = format!("POST / HTTP/1.1\r\nCookie: vetflow-8400={KEY}\r\n\r\n");
        assert!(site.respond(&written).starts_with("HTTP/1.1 405 "));
    }

    /// A run whose flow lost its task before a daemon took it.
    async fn stuck_run(store: &std::path::Path) -> String {
        let flow = |task| Flow::new("moved").task(Task::new(task, |_| std::future::pending()));
        let before = flow("work");
        let engine = Engine::new(store).lease(Duration::from_millis(100));
        let left = engine.run(&before, json!({}));
        let left = tokio::time::timeout(Duration::from_millis(200), left).await;
        assert!(left.is_err());
        let serving = Daemon::new(engine)
            .tick(Duration::from_millis(20))
            .flow(flow("other"), [])
            .run(CancellationToken::new());
        let found = async {
            loop {
                let filter = RunFilter::default().state(RunState::Stuck);
                let mut runs = Store::open(store).unwrap().runs(1, filter).unwrap();
                if let Some(run) = runs.pop() {
                    return run.id;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            _ = serving => panic!("the daemon stopped"),
            run = found => run,
        }
    }

    #[tokio::test]
    async fn runs_in_every_state_have_their_pages() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("store.db");
        let mut runs = vec![
            ("succeeded", run(&folder, "good", None).await),
            ("paused", run(&folder, "held", Some(Control::Pause)).await),
            (
                "cancelled",
                run(&folder, "dropped", Some(Control::Cancel)).await,
            ),
        ];
        let failing = Flow::new("bad").task(Task::new("work", |_| async {
            Err(TaskError::msg("it says <no> & leaves"))
        }));
        let failed = Engine::new(&path).run(&failing, json!({})).await.unwrap();
        runs.push(("failed", failed.run_id));
        let asking =
            Flow::new("asks").task(Task::new("work", |_| async { Ok(json!(1)) }).approve("ana"));
        let waiting = Engine::new(&path).run(&asking, json!({})).await.unwrap();
        runs.push(("waiting", waiting.run_id.clone()));
        runs.push(("stuck", stuck_run(&path).await));
        let slow = Flow::new("slow").task(Task::new("work", |_| std::future::pending()));
        let engine = Engine::new(&path);
        let stopped =
            tokio::time::timeout(Duration::from_millis(200), engine.run(&slow, json!({})));
        assert!(stopped.await.is_err());

        let site = site(&folder);
        let all = get(&site, "/runs");
        assert!(
            all.contains("<span class=\"running\">running</span>"),
            "{all}"
        );
        for (state, run) in &runs {
            let list = get(&site, &format!("/runs?state={state}&flow=&project="));
            assert!(list.contains(&format!("href=\"/runs/{run}\"")), "{list}");
            assert_eq!(list.matches("href=\"/runs/").count(), 1, "{list}");
            let page = get(&site, &format!("/runs/{run}"));
            assert!(
                page.contains(&format!("<span class=\"{state}\">{state}</span>, ")),
                "{page}"
            );
            assert!(
                page.contains(&format!("href=\"/runs/{run}/work\"")),
                "{page}"
            );
            let task = get(&site, &format!("/runs/{run}/work"));
            assert!(task.contains("<h2>History</h2>"), "{task}");
            // Only the flows made by `run` have a task after another.
            let drawn = page.contains("<svg class=\"graph\"");
            assert_eq!(drawn, page.contains("/after\""), "{page}");
        }
        // The first page says what is wrong with each, and leads to it.
        let first = get(&site, "/");
        let at = |text: &str| first.find(text).unwrap_or_else(|| panic!("{text} {first}"));
        assert!(at("work failed: it says &lt;no&gt; &amp; leaves") < at("/good</a>"));
        for (said, run) in [
            ("is paused", &runs[1].1),
            ("work failed: ", &runs[3].1),
            ("work waits for approval by ana", &runs[4].1),
            ("is stuck, ", &runs[5].1),
        ] {
            let said = format!("href=\"/runs/{run}\">{}</a> {said}", output::short(run));
            at(&said);
        }
        // Whoever has to approve it reads the output first.
        let asked = get(&site, &format!("/runs/{}/work", waiting.run_id));
        assert!(asked.contains("<h2>Output</h2><pre>1</pre>"), "{asked}");
        let (_, stuck) = runs.last().unwrap();
        let page = get(&site, &format!("/runs/{stuck}"));
        assert!(page.contains("has task `work`, not in the flow"), "{page}");
        assert!(get(&site, "/runs?flow=none").contains("There are no runs like that"));
    }

    #[tokio::test]
    async fn a_run_from_another_machine_says_so_and_does_not_count_today() {
        let [there, here] = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let run = run(&there, "good", None).await;
        let store = Store::open(there.path().join("store.db")).unwrap();
        let me = Identity::generate().unwrap();
        let mut packed = Vec::new();
        store
            .pack(&run, &me.public_key(), "ana", &mut packed)
            .unwrap();
        let store = Store::open(here.path().join("store.db")).unwrap();
        let known = Signers::of_user().unwrap();
        store
            .signed_by(me)
            .unpack(packed.as_slice(), &known)
            .unwrap();

        let site = site(&here);
        let page = get(&site, &format!("/runs/{run}"));
        assert!(
            page.contains("<p>ran on another machine, pulled from "),
            "{page}"
        );
        let first = get(&site, "/");
        assert!(first.contains("No flow has run today."), "{first}");
    }

    #[tokio::test]
    async fn what_a_run_wrote_never_becomes_part_of_the_page() {
        let folder = tempfile::tempdir().unwrap();
        let run = run(&folder, "good", None).await;
        let site = site(&folder);
        let page = get(&site, &format!("/runs/{run}"));
        assert!(
            page.contains("&quot;top&quot;: &quot;&lt;3&quot;"),
            "{page}"
        );
        let task = get(&site, &format!("/runs/{run}/work"));
        assert!(task.contains("&lt;b&gt;started&lt;/b&gt;"), "{task}");
        assert!(!task.contains("<b>"), "{task}");
        let list = get(&site, "/runs?flow=%22%3E%3Cb%3E");
        assert!(list.contains("value=\"&quot;&gt;&lt;b&gt;\""), "{list}");
        let missing = get(&site, &format!("/runs/{run}/%3Cb%3E"));
        assert!(missing.starts_with("HTTP/1.1 404 "), "{missing}");
        assert!(missing.contains("has no task `&lt;b&gt;`"), "{missing}");
        for path in ["/runs/01ZZZZ", "/runs/", "/other"] {
            assert!(get(&site, path).starts_with("HTTP/1.1 404 "), "{path}");
        }
    }

    #[test]
    fn task_names_survive_the_address() {
        for name in ["report/clean", "fetch[a b]", "año?#%2F", "100%"] {
            assert_eq!(decode(&encode(name)), name);
            let plain = |c: char| c.is_ascii_alphanumeric() || "-_.%".contains(c);
            assert!(encode(name).chars().all(plain));
        }
        assert_eq!(decode("%zz%4"), "%zz%4");
        let query = parse_query("flow=a+b%26c&state=");
        assert_eq!(query["flow"], "a b&c");
        assert_eq!(query["state"], "");
    }

    #[test]
    fn a_browser_that_connects_and_says_nothing_does_not_hold_the_others() {
        let folder = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = listener.local_addr().unwrap();
        let site = Arc::new(site(&folder));
        thread::spawn(move || listen(&listener, &site));
        let _silent = TcpStream::connect(address).unwrap();
        let mut client = TcpStream::connect(address).unwrap();
        client.set_read_timeout(Some(PATIENCE / 2)).unwrap();
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
        let mut answer = String::new();
        client.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 403 "), "{answer}");
    }
}
