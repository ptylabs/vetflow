//! `vetflow top`, the runs and their tasks on the whole terminal. It reads the
//! store again twice a second, and its keys write the same requests as the
//! commands.

use std::io::{self, IsTerminal};
use std::time::{Duration, Instant};

use ratatui::crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout, Rect};
use ratatui::style::{Color, Style, Stylize};
use ratatui::text::Line;
use ratatui::widgets::{Cell, Paragraph, Row, Table, TableState, Wrap};
use ratatui::{DefaultTerminal, Frame};
use vetflow_core::{Control, RunFilter, Store};

use crate::task::TaskDetail;
use crate::{Result, control, logs, now_ms, output, timeline, view};

const REFRESH: Duration = Duration::from_millis(500);

/// Limit: older runs are only in `vetflow runs`, whose filters look at them all.
const LISTED_RUNS: u32 = 500;

const PAGE: isize = 10;

pub fn top(store: Store) -> Result {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err("`vetflow top` needs a terminal, `vetflow runs` prints the runs".into());
    }
    let mut app = App::open(store)?;
    let mut terminal = ratatui::try_init()?;
    let ended = follow(&mut app, &mut terminal);
    ratatui::restore();
    ended
}

/// Draws and answers keys until one of them leaves.
fn follow(app: &mut App, terminal: &mut DefaultTerminal) -> Result {
    let mut pause = REFRESH;
    let mut read_at = Instant::now();
    loop {
        terminal.draw(|frame| app.draw(frame))?;
        if event::poll(pause.saturating_sub(read_at.elapsed()))?
            && let Event::Key(key) = event::read()?
            && key.kind == KeyEventKind::Press
            && app.press(key)
        {
            return Ok(());
        }
        if read_at.elapsed() >= pause {
            let started = Instant::now();
            app.refresh();
            // A run with thousands of tasks takes longer to read, and is read less
            // often so that it never keeps the machine busy.
            pause = REFRESH.max(started.elapsed() * 10);
            read_at = Instant::now();
        }
    }
}

/// What a screen shows.
#[derive(Debug, Clone, PartialEq)]
enum Subject {
    Runs,
    Run(String),
    Timeline(String),
    Task(String, String),
    Logs(String, String),
}

struct Screen {
    subject: Subject,
    title: String,
    body: Body,
}

enum Body {
    List(List),
    Text(Text),
}

/// A table with one row selected.
#[derive(Default)]
struct List {
    headers: Vec<&'static str>,
    items: Vec<Item>,
    /// Only the rows with this text in some column are listed.
    filter: String,
    /// The key of the selected row, so that it stays selected when new rows push
    /// it down.
    selected: Option<String>,
    position: TableState,
}

struct Item {
    /// The id of the run or the name of the task.
    key: String,
    cells: Vec<String>,
    /// Shown below the table while the row is selected.
    note: Option<String>,
}

#[derive(Default)]
struct Text {
    text: String,
    /// The first line on the screen.
    first: usize,
    /// Whether it stays at the last line as the text grows.
    at_end: bool,
}

/// A request for a run, or for one of its tasks.
#[derive(Debug, Clone)]
struct Order {
    action: Control,
    run: String,
    task: Option<String>,
}

/// What the bottom of the screen asks for.
enum Prompt {
    Filter,
    Confirm(Order),
    Reason(Order, String),
}

struct App {
    store: Store,
    /// The list of runs and what was opened from it, the last one on the screen.
    screens: Vec<Screen>,
    prompt: Option<Prompt>,
    /// How the last key ended, until the next one.
    message: Option<String>,
}

impl App {
    fn open(store: Store) -> Result<App> {
        let mut app = App {
            store,
            screens: Vec::new(),
            prompt: None,
            message: None,
        };
        app.show(Subject::Runs)?;
        Ok(app)
    }

    fn screen(&mut self) -> &mut Screen {
        self.screens
            .last_mut()
            .expect("the list of runs never closes")
    }

    fn show(&mut self, subject: Subject) -> Result {
        let body = match &subject {
            Subject::Runs | Subject::Run(_) => Body::List(List::default()),
            subject => Body::Text(Text {
                at_end: matches!(subject, Subject::Logs(..)),
                ..Text::default()
            }),
        };
        let mut screen = Screen {
            subject,
            title: String::new(),
            body,
        };
        screen.read(&self.store)?;
        self.screens.push(screen);
        Ok(())
    }

    /// Reads the screen again. When that fails it keeps what it showed.
    fn refresh(&mut self) {
        let screen = self
            .screens
            .last_mut()
            .expect("the list of runs never closes");
        if let Err(error) = screen.read(&self.store) {
            self.message = Some(error.to_string());
        }
    }

    /// Answers a key, and returns whether it leaves.
    fn press(&mut self, key: KeyEvent) -> bool {
        if key.modifiers.contains(KeyModifiers::CONTROL) {
            return key.code == KeyCode::Char('c');
        }
        self.message = None;
        if let Some(prompt) = self.prompt.take() {
            self.answer(prompt, key.code);
            return false;
        }
        match key.code {
            KeyCode::Char('q') => return true,
            KeyCode::Esc => self.back(),
            KeyCode::Up | KeyCode::Char('k') => self.screen().step(-1),
            KeyCode::Down | KeyCode::Char('j') => self.screen().step(1),
            KeyCode::PageUp => self.screen().step(-PAGE),
            KeyCode::PageDown => self.screen().step(PAGE),
            KeyCode::Home | KeyCode::Char('g') => self.screen().step(isize::MIN),
            KeyCode::End | KeyCode::Char('G') => self.screen().step(isize::MAX),
            KeyCode::Char('/') if matches!(self.screen().body, Body::List(_)) => {
                self.prompt = Some(Prompt::Filter);
            }
            KeyCode::Enter | KeyCode::Char('l' | 't') => {
                if let Some(subject) = self.screen().leads_to(key.code)
                    && let Err(error) = self.show(subject)
                {
                    self.message = Some(error.to_string());
                }
            }
            KeyCode::Char(key) => self.order(key),
            _ => {}
        }
        false
    }

    /// Closes what is open, or takes the filter of a list away first.
    fn back(&mut self) {
        if let Body::List(list) = &mut self.screen().body
            && !list.filter.is_empty()
        {
            list.only(String::new());
        } else if self.screens.len() > 1 {
            self.screens.pop();
            self.refresh();
        }
    }

    /// Asks for what `key` does to the selected run or task. What cannot be
    /// undone asks first.
    fn order(&mut self, key: char) {
        let Some((run, task)) = self.screen().target() else {
            return;
        };
        let (action, needs_task) = match key {
            'p' => (Control::Pause, false),
            'r' => (Control::Resume, false),
            'c' => (Control::Cancel, false),
            'C' => (Control::CancelDownstream, true),
            'R' => (Control::Retry, true),
            'a' => (Control::Approve, true),
            'x' => (Control::Reject, true),
            _ => return,
        };
        if needs_task && task.is_none() {
            self.message = Some("open the run and select a task first".into());
            return;
        }
        // Only whole runs pause.
        let whole_run = matches!(action, Control::Pause | Control::Resume);
        let task = task.filter(|_| !whole_run);
        let order = Order { action, run, task };
        match action {
            Control::Cancel | Control::CancelDownstream => {
                self.prompt = Some(Prompt::Confirm(order));
            }
            Control::Reject => self.prompt = Some(Prompt::Reason(order, String::new())),
            _ => self.request(&order, None),
        }
    }

    fn answer(&mut self, prompt: Prompt, key: KeyCode) {
        match prompt {
            Prompt::Confirm(order) => match key {
                KeyCode::Char('y') => self.request(&order, None),
                _ => self.message = Some("nothing was cancelled".into()),
            },
            Prompt::Reason(order, mut reason) => match key {
                KeyCode::Esc => self.message = Some("nothing was rejected".into()),
                KeyCode::Enter if !reason.trim().is_empty() => {
                    self.request(&order, Some(reason.trim()));
                }
                key => {
                    edit(&mut reason, key);
                    self.prompt = Some(Prompt::Reason(order, reason));
                }
            },
            Prompt::Filter => {
                let Body::List(list) = &mut self.screen().body else {
                    return;
                };
                match key {
                    KeyCode::Enter => {}
                    KeyCode::Esc => list.only(String::new()),
                    key => {
                        let mut filter = list.filter.clone();
                        edit(&mut filter, key);
                        list.only(filter);
                        self.prompt = Some(Prompt::Filter);
                    }
                }
            }
        }
    }

    fn request(&mut self, order: &Order, reason: Option<&str>) {
        let task = order.task.as_deref();
        let asked = control::queue(&mut self.store, &order.run, task, order.action, reason);
        self.message = Some(asked.unwrap_or_else(|error| error.to_string()));
    }

    fn draw(&mut self, frame: &mut Frame) {
        let [title, body, last] = Layout::vertical([
            Constraint::Length(2),
            Constraint::Min(1),
            Constraint::Length(2),
        ])
        .areas(frame.area());
        let last_line = Paragraph::new(self.last_line()).wrap(Wrap { trim: true });
        let screen = self.screen();
        frame.render_widget(Line::from(screen.title.as_str()).bold(), title);
        match &mut screen.body {
            Body::List(list) => list.draw(frame, body),
            Body::Text(text) => text.draw(frame, body),
        }
        frame.render_widget(last_line, last);
    }

    /// The question being asked, how the last key ended, or the keys there are.
    fn last_line(&mut self) -> Line<'static> {
        match &self.prompt {
            Some(Prompt::Confirm(order)) => return confirmation(order).yellow().into(),
            Some(Prompt::Reason(order, reason)) => {
                let task = order.task.as_deref().unwrap_or_default();
                let question = format!("why is the output of {task} rejected? {reason}█");
                return question.yellow().into();
            }
            Some(Prompt::Filter) => {
                if let Body::List(list) = &self.screen().body {
                    return format!("/{}█", list.filter).yellow().into();
                }
            }
            None => {}
        }
        match &self.message {
            Some(message) => message.replace('\n', " ").yellow().into(),
            None => self.screen().keys().dim().into(),
        }
    }
}

fn confirmation(order: &Order) -> String {
    let run = output::short(&order.run);
    let what = match (&order.task, order.action) {
        (Some(task), Control::CancelDownstream) => {
            format!("{task} and everything after it in run {run}")
        }
        (Some(task), _) => format!("{task} in run {run}"),
        (None, _) => format!("the whole run {run}"),
    };
    format!("cancel {what}? y cancels it, any other key does not")
}

/// Types `key` at the end of `text`.
fn edit(text: &mut String, key: KeyCode) {
    match key {
        KeyCode::Char(typed) => text.push(typed),
        KeyCode::Backspace => {
            text.pop();
        }
        _ => {}
    }
}

impl Screen {
    fn read(&mut self, store: &Store) -> Result {
        let now = now_ms();
        match (&self.subject, &mut self.body) {
            (Subject::Runs, Body::List(list)) => {
                let runs = store.runs(LISTED_RUNS, RunFilter::default())?;
                self.title = match runs.len() {
                    0 => "vetflow has no runs in this store yet".into(),
                    n if n == LISTED_RUNS as usize => format!("vetflow, the last {n} runs"),
                    n => format!("vetflow, {}", crate::plural(n, "run", "runs")),
                };
                list.headers = vec!["RUN", "PROJECT", "FLOW", "STATE", "STARTED"];
                let items = runs.into_iter().map(|run| Item {
                    cells: vec![
                        output::short(&run.id).to_owned(),
                        run.project,
                        run.flow,
                        view::run_state(run.state.map(|s| s.to_string()), run.tolerated_failures),
                        output::time(run.created_at),
                    ],
                    key: run.id,
                    note: None,
                });
                list.set(items.collect());
            }
            (Subject::Run(run), Body::List(list)) => {
                let history = store.history(run)?;
                let usage = store.step_usage(run)?;
                self.title = heading(store, run, &view::run(&history, now))?;
                let costs: Vec<f64> = usage.values().filter_map(|used| used.cost).collect();
                if !costs.is_empty() {
                    self.title += &format!("  cost {}", output::cost(costs.iter().sum()));
                }
                let tasks = view::tasks(&history, now);
                let about: Vec<_> = tasks
                    .iter()
                    .map(|task| (task.task.clone(), task.reason.clone()))
                    .collect();
                let (headers, rows) = view::task_table(tasks, &usage);
                list.headers = headers;
                let items = about.into_iter().zip(rows);
                let items = items.map(|((key, note), cells)| Item { key, cells, note });
                list.set(items.collect());
            }
            (Subject::Timeline(run), Body::Text(text)) => {
                let history = store.history(run)?;
                self.title = heading(store, run, &view::run(&history, now))?;
                let columns = console::Term::stdout().size().1;
                text.text = timeline::text(&history, now, columns.into());
            }
            (Subject::Task(run, task), Body::Text(text)) => {
                self.title = format!("{task} in run {}", output::short(run));
                text.text = TaskDetail::read(store, run, task)?.text()?;
            }
            (Subject::Logs(run, task), Body::Text(text)) => {
                self.title = format!("log of {task} in run {}", output::short(run));
                text.text = logs::text(store, run, task)?;
                if text.text.is_empty() {
                    text.text = "it has written nothing".into();
                }
            }
            _ => unreachable!("`App::show` gives each subject its body"),
        }
        Ok(())
    }

    /// The run on the screen or selected in it, with its task.
    fn target(&self) -> Option<(String, Option<String>)> {
        let selected = match &self.body {
            Body::List(list) => list.selected.clone(),
            Body::Text(_) => None,
        };
        match &self.subject {
            Subject::Runs => selected.map(|run| (run, None)),
            Subject::Run(run) => Some((run.clone(), selected)),
            Subject::Timeline(run) => Some((run.clone(), None)),
            Subject::Task(run, task) | Subject::Logs(run, task) => {
                Some((run.clone(), Some(task.clone())))
            }
        }
    }

    /// What `key` opens from here.
    fn leads_to(&self, key: KeyCode) -> Option<Subject> {
        let (run, task) = self.target()?;
        match (&self.subject, key, task) {
            (Subject::Runs, KeyCode::Enter, _) => Some(Subject::Run(run)),
            (Subject::Runs | Subject::Run(_), KeyCode::Char('t'), _) => {
                Some(Subject::Timeline(run))
            }
            (Subject::Run(_), KeyCode::Enter, Some(task)) => Some(Subject::Task(run, task)),
            (Subject::Run(_) | Subject::Task(..), KeyCode::Char('l'), Some(task)) => {
                Some(Subject::Logs(run, task))
            }
            _ => None,
        }
    }

    fn step(&mut self, by: isize) {
        match &mut self.body {
            Body::List(list) => list.step(by),
            Body::Text(text) => text.step(by),
        }
    }

    fn keys(&self) -> &'static str {
        match self.subject {
            Subject::Runs => {
                "enter open  t timeline  p pause  r resume  c cancel  / filter  q quit"
            }
            Subject::Run(_) => {
                "enter open  l log  t timeline  c cancel  C with what follows  R retry  a approve  x reject  p pause  r resume  / filter  esc back"
            }
            Subject::Timeline(_) => "p pause  r resume  c cancel the run  esc back  q quit",
            Subject::Task(..) => {
                "l log  c cancel  C with what follows  R retry  a approve  x reject  esc back  q quit"
            }
            Subject::Logs(..) => "G follow the end  g start  esc back  q quit",
        }
    }
}

/// The line above the tasks of a run.
fn heading(store: &Store, run_id: &str, run: &view::RunRow) -> Result<String> {
    let info = store.run_info(run_id)?;
    Ok(format!(
        "{}  {}  {}  {}  {}",
        output::short(run_id),
        info.project,
        info.flow,
        view::run_state(run.state.clone(), run.tolerated_failures),
        output::or_dash(run.duration_ms.map(output::duration)),
    ))
}

impl List {
    /// Puts new rows in the list and keeps the selected one. When it is gone, the
    /// one in its place is selected.
    fn set(&mut self, items: Vec<Item>) {
        self.items = items;
        self.select(
            self.place()
                .unwrap_or(self.position.selected().unwrap_or(0)),
        );
    }

    /// Lists only the rows with `filter`. When that leaves the selected one out, the
    /// first of them is selected.
    fn only(&mut self, filter: String) {
        self.filter = filter;
        self.select(self.place().unwrap_or(0));
    }

    fn listed(&self) -> Vec<&Item> {
        let filter = self.filter.to_lowercase();
        let matches = |item: &&Item| {
            let mut cells = item.cells.iter();
            cells.any(|cell| cell.to_lowercase().contains(&filter))
        };
        self.items.iter().filter(matches).collect()
    }

    /// Where the selected row is among the listed ones.
    fn place(&self) -> Option<usize> {
        let selected = self.selected.as_ref()?;
        self.listed().iter().position(|item| item.key == *selected)
    }

    /// Selects the row in `place`, or the last one when there are fewer.
    fn select(&mut self, place: usize) {
        let listed = self.listed();
        let place = place.min(listed.len().saturating_sub(1));
        self.selected = listed.get(place).map(|item| item.key.clone());
        self.position
            .select(self.selected.is_some().then_some(place));
    }

    fn step(&mut self, by: isize) {
        self.select(self.place().unwrap_or(0).saturating_add_signed(by));
    }

    fn draw(&mut self, frame: &mut Frame, area: Rect) {
        let listed = self.listed();
        let note = self
            .place()
            .and_then(|place| listed[place].note.as_deref())
            .map(|note| wrap(note, area.width.into()))
            .unwrap_or_default();
        let note_height = note.len().min(usize::from(area.height) / 3) as u16;
        let [table, below] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(note_height)]).areas(area);
        let widths = (0..self.headers.len()).map(|column| {
            let cells = listed.iter().map(|item| item.cells[column].chars().count());
            let widest = cells.max().unwrap_or(0);
            Constraint::Length(widest.max(self.headers[column].len()) as u16)
        });
        let rows = listed.iter().map(|item| {
            Row::new(item.cells.iter().zip(&self.headers).map(|(cell, header)| {
                let style = match *header {
                    "STATE" => state_style(cell),
                    _ => Style::new(),
                };
                Cell::from(cell.as_str()).style(style)
            }))
        });
        let grid = Table::new(rows, widths.collect::<Vec<_>>())
            .header(Row::new(self.headers.iter().copied()).dim())
            .column_spacing(2)
            .highlight_symbol("> ")
            .row_highlight_style(Style::new().bold());
        let mut position = self.position;
        frame.render_stateful_widget(grid, table, &mut position);
        frame.render_widget(Paragraph::new(note.join("\n")), below);
        self.position = position;
    }
}

/// The colour of a state, which is always written too.
fn state_style(state: &str) -> Style {
    let word = state.split(' ').next().unwrap_or_default();
    match word {
        "succeeded" | "done" | "verified" => Color::Green.into(),
        "failed" | "stuck" => Color::Red.into(),
        "running" => Color::Cyan.into(),
        "waiting" | "paused" => Color::Yellow.into(),
        _ => Style::new().dim(),
    }
}

impl Text {
    fn step(&mut self, by: isize) {
        self.at_end = by == isize::MAX;
        self.first = self.first.saturating_add_signed(by);
    }

    fn draw(&mut self, frame: &mut Frame, area: Rect) {
        let lines = wrap(&self.text, area.width.into());
        let last_first = lines.len().saturating_sub(area.height.into());
        self.first = match self.at_end {
            true => last_first,
            false => self.first.min(last_first),
        };
        let shown = lines[self.first..].iter().take(area.height.into());
        let shown: Vec<Line> = shown.map(|line| line.as_str().into()).collect();
        frame.render_widget(Paragraph::new(shown), area);
    }
}

/// The lines of `text`, with those longer than `width` characters cut in several.
fn wrap(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    for line in text.lines() {
        let line: Vec<char> = line.replace('\t', "    ").chars().collect();
        if line.is_empty() {
            lines.push(String::new());
        }
        lines.extend(line.chunks(width.max(1)).map(|part| part.iter().collect()));
    }
    lines
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use serde_json::json;
    use vetflow_core::{Engine, Flow, RunState, Task, TaskError};

    use super::*;

    /// An app over a store in `folder` where `demo` runs `clean`, which works,
    /// `send`, which fails, and `publish`, which waits for a person.
    async fn demo(folder: &tempfile::TempDir) -> (App, String) {
        let path = folder.path().join("store.db");
        let flow = Flow::new("demo")
            .task(Task::new("clean", |_| async {
                Ok(json!("the clean data"))
            }))
            .task(Task::new("send", |ctx| async move {
                ctx.log("connecting");
                Err(TaskError::msg("the server is down"))
            }))
            .task(Task::new("publish", |_| async { Ok(json!(1)) }).approve("the editor"));
        let run = Engine::new(&path).run(&flow, json!({})).await.unwrap();
        assert_eq!(run.state, RunState::Waiting);
        (App::open(Store::open(&path).unwrap()).unwrap(), run.run_id)
    }

    fn press(app: &mut App, keys: &str) {
        for key in keys.chars() {
            let code = match key {
                '\n' => KeyCode::Enter,
                '\x1b' => KeyCode::Esc,
                key => KeyCode::Char(key),
            };
            assert!(!app.press(code.into()));
        }
    }

    /// What the terminal shows, without the spaces at the end of its lines.
    fn drawn(app: &mut App) -> String {
        let mut terminal = Terminal::new(TestBackend::new(110, 16)).unwrap();
        terminal.draw(|frame| app.draw(frame)).unwrap();
        lines(&terminal)
    }

    fn lines(terminal: &Terminal<TestBackend>) -> String {
        let buffer = terminal.backend().buffer();
        let width = usize::from(buffer.area.width);
        let rows = buffer.content().chunks(width).map(|row| {
            let row: String = row.iter().map(|cell| cell.symbol()).collect();
            row.trim_end().to_owned()
        });
        rows.collect::<Vec<_>>().join("\n")
    }

    fn list(rows: &[(&str, &str, Option<&str>)]) -> List {
        let mut list = List {
            headers: vec!["TASK", "STATE"],
            ..List::default()
        };
        list.set(items(rows));
        list
    }

    fn items(rows: &[(&str, &str, Option<&str>)]) -> Vec<Item> {
        let items = rows.iter().map(|(task, state, note)| Item {
            key: (*task).to_owned(),
            cells: vec![(*task).to_owned(), (*state).to_owned()],
            note: note.map(str::to_owned),
        });
        items.collect()
    }

    fn draw_list(list: &mut List, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        let draw = |frame: &mut Frame| list.draw(frame, frame.area());
        terminal.draw(draw).unwrap();
        lines(&terminal)
    }

    #[test]
    fn a_list_marks_the_selected_row_and_shows_its_note_below() {
        let mut list = list(&[
            ("extract", "done", None),
            ("send", "failed", Some("the server is down")),
        ]);
        list.step(1);
        let expected = [
            "  TASK     STATE",
            "  extract  done",
            "> send     failed",
            "",
            "the server is dow",
            "n",
        ];
        assert_eq!(draw_list(&mut list, 17, 6), expected.join("\n"));
    }

    #[test]
    fn the_selected_row_stays_selected_when_others_appear() {
        let mut list = list(&[("b", "running", None), ("a", "done", None)]);
        list.step(1);
        list.set(items(&[
            ("d", "running", None),
            ("c", "running", None),
            ("b", "running", None),
            ("a", "done", None),
        ]));
        assert_eq!(list.selected.as_deref(), Some("a"));
        // It goes away, and the last one takes its place.
        list.set(items(&[("d", "running", None), ("c", "running", None)]));
        assert_eq!(list.selected.as_deref(), Some("c"));
        list.set(Vec::new());
        assert_eq!(list.selected, None);
    }

    #[test]
    fn a_text_follows_its_end_until_it_is_scrolled() {
        let mut text = Text {
            text: "one\ntwo\n123456".into(),
            at_end: true,
            ..Text::default()
        };
        let shown = |text: &mut Text| {
            let mut terminal = Terminal::new(TestBackend::new(4, 2)).unwrap();
            let draw = |frame: &mut Frame| text.draw(frame, frame.area());
            terminal.draw(draw).unwrap();
            lines(&terminal)
        };
        // `123456` does not fit in four columns and takes two lines.
        assert_eq!(shown(&mut text), "1234\n56");
        text.text += "\nfour";
        assert_eq!(shown(&mut text), "56\nfour");
        text.step(-1);
        text.text += "\nfive";
        assert_eq!(shown(&mut text), "1234\n56");
        text.step(isize::MIN);
        assert_eq!(shown(&mut text), "one\ntwo");
    }

    #[tokio::test]
    async fn runs_tasks_and_logs_open_one_from_the_other() {
        let folder = tempfile::tempdir().unwrap();
        let (mut app, run) = demo(&folder).await;
        let runs = drawn(&mut app);
        assert!(runs.starts_with("vetflow, 1 run\n"), "{runs}");
        assert!(runs.contains(&format!("> {}  ", &run[..12])), "{runs}");
        assert!(runs.contains("  demo  waiting  "), "{runs}");

        press(&mut app, "\n");
        let tasks = drawn(&mut app);
        assert!(tasks.contains("  demo  waiting  "), "{tasks}");
        assert!(tasks.contains("> clean "), "{tasks}");
        press(&mut app, "/send\n");
        let tasks = drawn(&mut app);
        assert!(tasks.contains("> send "), "{tasks}");
        assert!(tasks.contains("the server is down"), "{tasks}");
        assert!(!tasks.contains("clean"), "{tasks}");

        press(&mut app, "\n");
        let task = drawn(&mut app);
        assert!(task.starts_with("send in run "), "{task}");
        assert!(task.contains("the server is down"), "{task}");
        press(&mut app, "l");
        let log = drawn(&mut app);
        assert!(log.starts_with("log of send in run "), "{log}");
        assert!(log.contains("connecting"), "{log}");

        // Back at the tasks, first the filter goes and then the run.
        press(&mut app, "\x1b\x1b");
        assert!(!drawn(&mut app).contains("clean"));
        press(&mut app, "\x1b");
        assert!(drawn(&mut app).contains("clean"));
        press(&mut app, "t");
        assert!(drawn(&mut app).contains('░'));
        press(&mut app, "\x1b\x1b\x1b");
        assert!(drawn(&mut app).starts_with("vetflow, 1 run\n"));
    }

    #[tokio::test]
    async fn cancelling_and_rejecting_ask_first() {
        let folder = tempfile::tempdir().unwrap();
        let (mut app, _) = demo(&folder).await;
        let path = folder.path().join("store.db");
        let requests = || -> Vec<(String, Option<String>, bool)> {
            let store = rusqlite::Connection::open(&path).unwrap();
            let query = "SELECT action, task, reason IS NOT NULL FROM controls ORDER BY id";
            let mut query = store.prepare(query).unwrap();
            let rows = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)));
            rows.unwrap().map(|row| row.unwrap()).collect()
        };
        press(&mut app, "c");
        assert!(drawn(&mut app).contains("cancel the whole run"));
        press(&mut app, "n");
        assert!(drawn(&mut app).contains("nothing was cancelled"));

        press(&mut app, "\n/publish\nx");
        assert!(drawn(&mut app).contains("why is the output of publish rejected?"));
        // Without a reason it keeps asking, and `q` is a letter like the others.
        press(&mut app, "\nq\x1b");
        assert!(drawn(&mut app).contains("nothing was rejected"));
        assert_eq!(requests(), []);

        press(&mut app, "xtoo long\n");
        assert!(drawn(&mut app).contains("requested reject for "));
        press(&mut app, "Cy");
        let publish = Some("publish".to_owned());
        assert_eq!(
            requests(),
            [
                ("reject".to_owned(), publish.clone(), true),
                ("cancel_downstream".to_owned(), publish, false),
            ]
        );
        // What the task cannot take is told, as the command does.
        press(&mut app, "R");
        assert!(drawn(&mut app).contains("only failed or cancelled tasks can be retried"));
    }
}
