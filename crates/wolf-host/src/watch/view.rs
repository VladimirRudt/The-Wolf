//! The live view: ratatui charts and panels over the tapped [`Watch`] state, key handling,
//! and the output panel. The panel's data comes from three sources: storage queries that
//! go through the writer ([`StoreOp::Query`]) — the writer owns the store file, so it is
//! the only safe reader while the host runs; background jobs (heap snapshots, `.briefcase`
//! analysis, allocation sampling) that run on their own threads and report over a channel;
//! and the tapped state itself (`metrics`, `help`).
//!
//! Keys: `Tab` cycles the focused target, `s` captures a heap snapshot of it, `:` opens
//! the command line (every CLI/MCP feature — see [`super::commands`]), `t`/`e`/`p` are
//! shortcut queries (targets, events, points), `↑`/`↓` scroll the panel, `q`/`Esc` stop.
//! Rendering is a full redraw of a fixed layout; ratatui diffs it onto the terminal.

use std::io::{self, Stdout};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::time::Duration;

use crossterm::event::{self, KeyCode, KeyEventKind};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::symbols;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Axis, Block, Chart, Dataset, GraphType, List, ListItem, Paragraph};
use ratatui::{Frame, Terminal};
use wolf_contract::{SeriesDescriptor, TargetId, Timestamp, Unit};

use super::commands::{self, Command};
use super::{
    ALLOC_RATE, COMMITTED, FRAGMENTATION, GENERATIONS, HEAP_SIZE, HEAP_TOTAL, HISTORY, PRIVATE,
    RSS, THREADS, TIME_IN_GC, TargetState, Watch, bytes, clock, uptime,
};
use crate::host::{CaptureResult, Captures};
use crate::writer::{Query, QueryOp, QueryOutcome, QueryReply, StoreOp};

const MIB: f64 = 1024.0 * 1024.0;
/// Default look-back of the panel's point/event queries (`e`/`p` keys).
const QUERY_RANGE_NS: i64 = 3_600_000_000_000;
/// Panel line length cap.
const LINE_CAP: usize = 100;

/// Kinds worth a timeline marker, in storage order (same list as the MCP `list_markers`).
const MARKER_KINDS: &[&str] = &[
    "target.attached",
    "target.detached",
    "session.started",
    "session.lost",
    "dotnet.snapshot.started",
    "dotnet.snapshot.finished",
    "dotnet.snapshot.failed",
];

/// Raw mode + alternate screen while a watch screen (view or picker) runs; drop restores.
#[derive(Debug)]
pub(crate) struct TerminalGuard {
    _private: (),
}

impl TerminalGuard {
    fn enter() -> io::Result<Self> {
        crossterm::terminal::enable_raw_mode()?;
        crossterm::execute!(
            io::stdout(),
            crossterm::terminal::EnterAlternateScreen,
            crossterm::cursor::Hide
        )?;
        Ok(Self { _private: () })
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = crossterm::terminal::disable_raw_mode();
        let _ = crossterm::execute!(
            io::stdout(),
            crossterm::cursor::Show,
            crossterm::terminal::LeaveAlternateScreen
        );
    }
}

/// A prepared terminal for any watch screen.
pub(crate) fn terminal() -> io::Result<(TerminalGuard, Terminal<CrosstermBackend<Stdout>>)> {
    let guard = TerminalGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    terminal.clear()?;
    Ok((guard, terminal))
}

/// The live view: owns the terminal, draws the tapped state.
#[derive(Debug)]
pub(crate) struct View {
    _guard: TerminalGuard,
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

impl View {
    pub(crate) fn enter() -> io::Result<Self> {
        let (guard, terminal) = terminal()?;
        Ok(Self {
            _guard: guard,
            terminal,
        })
    }

    pub(crate) fn draw(&mut self, watch: &Watch, view: &mut ViewState) {
        drain_job(view);
        drain_panel(&mut view.panel);
        let _ = self.terminal.draw(|frame| draw_frame(frame, watch, view));
    }
}

/// One in-flight background job: a heap snapshot, an allocation sampling run, or a
/// `.briefcase` analysis command. The channel yields the panel text (and, for
/// snapshots, the artifact path) exactly once.
#[derive(Debug)]
struct Job {
    title: String,
    rx: Receiver<CaptureResult>,
}

/// Collects the job's result; renders it into the panel's lines when it is in. A
/// snapshot's artifact joins the session snapshots (the default file arguments).
fn drain_job(view: &mut ViewState) {
    let Some(job) = &view.job else { return };
    let Ok((text, artifact)) = job.rx.try_recv() else {
        return;
    };
    if let Some(path) = artifact {
        view.session_snapshots.push(path);
    }
    view.scroll = 0;
    view.panel = Panel::idle();
    view.panel.title = job.title.clone();
    view.panel.lines = text.lines().map(str::to_owned).collect();
    view.job = None;
}

/// Everything the view needs that is not tapped telemetry: focus, scroll, the output
/// panel, the `:` command line, and the session's own snapshots.
#[derive(Debug)]
pub(crate) struct ViewState {
    /// Index into `Watch`'s target list; `Tab` cycles it.
    focus: usize,
    /// Output panel scroll offset in lines.
    scroll: u16,
    panel: Panel,
    /// The running background job, until its result lands in the panel.
    job: Option<Job>,
    /// The `:` command line being edited.
    input: Option<String>,
    /// Snapshots taken this session, oldest first; the default files of the analysis
    /// commands (`open`, `diff`, …).
    session_snapshots: Vec<PathBuf>,
}

impl Default for ViewState {
    fn default() -> Self {
        Self {
            focus: 0,
            scroll: 0,
            panel: Panel::idle(),
            job: None,
            input: None,
            session_snapshots: Vec::new(),
        }
    }
}

impl ViewState {
    /// Drains the pending key events and applies them.
    pub(crate) fn handle_input(
        &mut self,
        watch: &Watch,
        store_input: &SyncSender<StoreOp>,
        shutdown: &Arc<AtomicBool>,
        captures: Option<&Captures>,
    ) {
        while event::poll(Duration::ZERO).unwrap_or(false) {
            let Ok(event::Event::Key(key)) = event::read() else {
                continue;
            };
            if key.kind != KeyEventKind::Press {
                continue;
            }
            if self.input.is_some() {
                self.handle_command_key(key.code, watch, store_input, captures);
                continue;
            }
            match key.code {
                KeyCode::Char('q') | KeyCode::Esc => shutdown.store(true, Ordering::Relaxed),
                KeyCode::Tab => {
                    let count = watch.lock().targets.len();
                    if count > 0 {
                        self.focus = (self.focus + 1) % count;
                    }
                }
                KeyCode::Up => self.scroll = self.scroll.saturating_sub(1),
                KeyCode::Down => self.scroll = self.scroll.saturating_add(1),
                KeyCode::PageUp => self.scroll = self.scroll.saturating_sub(10),
                KeyCode::PageDown => self.scroll = self.scroll.saturating_add(10),
                KeyCode::Char(':') => self.input = Some(String::new()),
                KeyCode::Char('s') => {
                    if let Some(captures) = captures {
                        self.start_snapshot(watch, captures);
                    }
                }
                KeyCode::Char('t') => {
                    self.start_query(QueryOp::Targets, "targets".to_owned(), store_input);
                }
                KeyCode::Char('e') => {
                    if let Some(target) = self.focused_target(watch) {
                        let op = QueryOp::Events {
                            target: target.clone(),
                            range: last_hour(),
                        };
                        self.start_query(op, format!("events of {target} (1 h)"), store_input);
                    }
                }
                KeyCode::Char('p') => {
                    if let Some(target) = self.focused_target(watch) {
                        let series = SeriesDescriptor::new(
                            target.clone(),
                            HEAP_TOTAL,
                            Default::default(),
                            Unit::Bytes,
                        )
                        .id();
                        let op = QueryOp::Points {
                            series,
                            range: last_hour(),
                        };
                        self.start_query(
                            op,
                            format!("points {HEAP_TOTAL} of {target} (1 h)"),
                            store_input,
                        );
                    }
                }
                _ => {}
            }
        }
    }

    /// One key while the `:` command line is open: edit, run on Enter, cancel on Esc.
    fn handle_command_key(
        &mut self,
        code: KeyCode,
        watch: &Watch,
        store_input: &SyncSender<StoreOp>,
        captures: Option<&Captures>,
    ) {
        let input = self.input.as_mut().expect("command line is open");
        match code {
            KeyCode::Esc => self.input = None,
            KeyCode::Enter => {
                let line = std::mem::take(input);
                self.input = None;
                self.execute(&line, watch, store_input, captures);
            }
            KeyCode::Backspace => {
                input.pop();
            }
            KeyCode::Char(c) => input.push(c),
            _ => {}
        }
    }

    /// Runs one `:` command line.
    fn execute(
        &mut self,
        line: &str,
        watch: &Watch,
        store_input: &SyncSender<StoreOp>,
        captures: Option<&Captures>,
    ) {
        let command = match commands::parse(line) {
            Ok(command) => command,
            Err(error) => return self.show("command", vec![error]),
        };
        let minutes_range = |minutes: u64| {
            let end = Timestamp::now();
            Timestamp::from_nanos(
                end.as_nanos()
                    .saturating_sub(minutes as i64 * 60 * 1_000_000_000),
            )..end
        };
        match command {
            Command::Help => self.show("help", commands::help_lines()),
            Command::Metrics => self.show_metrics(watch),
            Command::Targets => {
                self.start_query(QueryOp::Targets, "targets".to_owned(), store_input)
            }
            Command::Events { minutes } => {
                let Some(target) = self.focused_target(watch) else {
                    return self.no_target();
                };
                let op = QueryOp::Events {
                    target: target.clone(),
                    range: minutes_range(minutes),
                };
                self.start_query(
                    op,
                    format!("events of {target} ({minutes} min)"),
                    store_input,
                );
            }
            Command::Markers { minutes } => {
                let Some(target) = self.focused_target(watch) else {
                    return self.no_target();
                };
                let op = QueryOp::Events {
                    target: target.clone(),
                    range: minutes_range(minutes),
                };
                self.start_query(
                    op,
                    format!("markers of {target} ({minutes} min)"),
                    store_input,
                );
                self.panel.markers_only = true;
            }
            Command::Series {
                metric,
                generation,
                minutes,
            } => {
                let Some(target) = self.focused_target(watch) else {
                    return self.no_target();
                };
                let series = {
                    let state = watch.lock();
                    state
                        .current
                        .get(&target)
                        .and_then(|t| t.series_id(&metric, generation.as_deref()))
                };
                let Some(series) = series else {
                    return self.show(
                        "series",
                        vec![format!(
                            "no tapped series {metric:?}{} for {target} — try `metrics`",
                            generation.map_or(String::new(), |g| format!(" ({g})"))
                        )],
                    );
                };
                let op = QueryOp::Points {
                    series,
                    range: minutes_range(minutes),
                };
                self.start_query(
                    op,
                    format!("series {metric} of {target} ({minutes} min)"),
                    store_input,
                );
            }
            Command::Situation { minutes } => {
                let Some(target) = self.focused_target(watch) else {
                    return self.no_target();
                };
                let op = QueryOp::Situation {
                    target: target.clone(),
                    window_secs: minutes * 60,
                };
                self.start_query(
                    op,
                    format!("situation of {target} ({minutes} min)"),
                    store_input,
                );
            }
            Command::Snapshots => {
                self.start_query(QueryOp::Artifacts, "snapshots".to_owned(), store_input)
            }
            Command::Snapshot => match captures {
                Some(captures) => self.start_snapshot(watch, captures),
                None => self.show("snapshot", vec!["snapshots are not available".to_owned()]),
            },
            Command::Allocs { seconds } => {
                let (Some(captures), Some(target)) = (captures, self.focused_target(watch)) else {
                    return self.no_target();
                };
                let pid = target.pid();
                let title = format!("allocs of {target} ({seconds} s)");
                self.start_job(
                    title,
                    captures.start_allocs(pid, seconds),
                    vec![
                        format!(
                            "sampling allocations of {target} for {seconds} s (plus the rundown)…"
                        ),
                        "the report lands here; the telemetry session is unaffected".to_owned(),
                    ],
                );
            }
            Command::Open { file } => self.file_job(captures, "open", file, move |file| {
                commands::open_lines(&file, 15)
            }),
            Command::Types {
                file,
                retained,
                top,
            } => self.file_job(captures, "types", file, move |file| {
                commands::types_lines(&file, retained, top)
            }),
            Command::Dominators { file, top } => {
                self.file_job(captures, "dominators", file, move |file| {
                    commands::dominators_lines(&file, top)
                })
            }
            Command::Analyze { file } => self.file_job(captures, "analyze", file, move |file| {
                commands::analyze_lines(&file)
            }),
            Command::Path { file, type_name } => {
                self.file_job(captures, "path", file, move |file| {
                    commands::path_lines(&file, &type_name)
                })
            }
            Command::Diff { a, b, top } => self.diff_job(captures, a, b, top),
        }
    }

    /// Renders lines into the panel immediately (help, errors, tapped-state answers).
    fn show(&mut self, title: &str, lines: Vec<String>) {
        self.scroll = 0;
        self.panel = Panel::idle();
        self.panel.title = title.to_owned();
        self.panel.lines = lines;
    }

    fn no_target(&mut self) {
        self.show(
            "command",
            vec!["no target yet — wait for an attach, then Tab to it".to_owned()],
        );
    }

    /// `metrics`: the focused target's tapped series and their latest values.
    fn show_metrics(&mut self, watch: &Watch) {
        let Some(target) = self.focused_target(watch) else {
            return self.no_target();
        };
        let state = watch.lock();
        let Some(current) = state.current.get(&target) else {
            return self.no_target();
        };
        let mut rows: Vec<(&str, &super::SeriesMeta, Option<f64>)> = current
            .series
            .iter()
            .map(|(id, meta)| {
                let latest = current.latest.get(id).copied();
                (meta.0.as_str(), meta, latest)
            })
            .collect();
        rows.sort_by_key(|(metric, ..)| *metric);
        let mut lines = vec![format!("tapped series of {target}")];
        for (metric, (_, labels), latest) in rows {
            let generation = labels
                .get("generation")
                .map_or(String::new(), |g| format!(" [{g}]"));
            let value = latest.map_or("—".to_owned(), |v| format!("{v:.0}"));
            lines.push(cap(&format!("{metric}{generation}  {value}")));
        }
        drop(state);
        self.show("metrics", lines);
    }

    fn focused_target(&self, watch: &Watch) -> Option<TargetId> {
        watch.lock().targets.get(self.focus).cloned()
    }

    /// Starts one heap snapshot of the focused target; the result lands in the panel.
    fn start_snapshot(&mut self, watch: &Watch, captures: &Captures) {
        let Some(target) = self.focused_target(watch) else {
            return self.no_target();
        };
        let rx = captures.start(target.clone());
        self.start_job(
            format!("snapshot of {target}"),
            rx,
            vec![
                "capturing a heap snapshot (induces a full GC on the target)…".to_owned(),
                "the result lands here; lifecycle events land in the store".to_owned(),
            ],
        );
    }

    /// Registers one background job; its result lands in the panel. One at a time.
    fn start_job(&mut self, title: String, rx: Receiver<CaptureResult>, pending: Vec<String>) {
        if self.job.is_some() {
            return self.show(
                "busy",
                vec!["a job is already running; wait for its result".to_owned()],
            );
        }
        self.scroll = 0;
        self.panel = Panel::idle();
        self.panel.title = title.clone();
        self.panel.lines = pending;
        self.job = Some(Job { title, rx });
    }

    /// The artifact directory the session's snapshots land in.
    fn artifact_dir(&self, captures: Option<&Captures>) -> PathBuf {
        captures
            .map(|captures| captures.out_dir().to_path_buf())
            .unwrap_or_else(std::env::temp_dir)
    }

    /// Resolves an optional file argument against the session snapshots and the
    /// artifact directory.
    fn resolve(
        &self,
        file: Option<String>,
        captures: Option<&Captures>,
    ) -> Result<PathBuf, String> {
        match file {
            Some(arg) => commands::resolve_file(&arg, &self.artifact_dir(captures)),
            None => self
                .session_snapshots
                .last()
                .cloned()
                .ok_or_else(|| "no file given and no snapshot taken this session".to_owned()),
        }
    }

    /// Runs one `.briefcase` analysis command on a worker thread.
    fn file_job(
        &mut self,
        captures: Option<&Captures>,
        name: &str,
        file: Option<String>,
        run: impl FnOnce(PathBuf) -> Result<Vec<String>, String> + Send + 'static,
    ) {
        let file = match self.resolve(file, captures) {
            Ok(file) => file,
            Err(error) => return self.show(name, vec![error]),
        };
        let title = format!("{name} {}", file.display());
        let (tx, rx) = mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name(format!("wolf-analysis-tui-{name}"))
            .spawn(move || {
                let text = match run(file) {
                    Ok(lines) => lines.join("\n"),
                    Err(error) => error,
                };
                let _ = tx.send((text, None));
            });
        match spawned {
            Ok(_) => self.start_job(title, rx, vec!["analyzing…".to_owned()]),
            Err(error) => self.show(name, vec![format!("could not start the job: {error}")]),
        }
    }

    /// `diff`: the two files default to the session's two most recent snapshots.
    fn diff_job(
        &mut self,
        captures: Option<&Captures>,
        a: Option<String>,
        b: Option<String>,
        top: usize,
    ) {
        let dir = self.artifact_dir(captures);
        let recent = &self.session_snapshots;
        let resolve = |file: Option<String>, fallback: Option<&PathBuf>| match file {
            Some(arg) => commands::resolve_file(&arg, &dir),
            None => fallback
                .cloned()
                .ok_or_else(|| "no files given and fewer than two session snapshots".to_owned()),
        };
        let (file_a, file_b) = match (a, b) {
            (None, None) => match (recent.len().checked_sub(2), recent.last()) {
                (Some(prev), Some(last)) => (
                    resolve(None, Some(&recent[prev])),
                    resolve(None, Some(last)),
                ),
                _ => (
                    Err("no files given and fewer than two session snapshots".to_owned()),
                    Err(String::new()),
                ),
            },
            (a, b) => (resolve(a, None), resolve(b, recent.last())),
        };
        let mut errors = Vec::new();
        if let Err(error) = &file_a {
            errors.push(format!("first file: {error}"));
        }
        if let Err(error) = &file_b {
            if !error.is_empty() {
                errors.push(format!("second file: {error}"));
            }
        }
        if !errors.is_empty() {
            return self.show("diff", errors);
        }
        let (Ok(file_a), Ok(file_b)) = (file_a, file_b) else {
            unreachable!("errors returned above");
        };
        let title = format!("diff {} → {}", file_a.display(), file_b.display());
        let (tx, rx) = mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name("wolf-analysis-tui-diff".to_owned())
            .spawn(move || {
                let text = match commands::diff_lines(&file_a, &file_b, top) {
                    Ok(lines) => lines.join("\n"),
                    Err(error) => error,
                };
                let _ = tx.send((text, None));
            });
        match spawned {
            Ok(_) => self.start_job(title, rx, vec!["analyzing…".to_owned()]),
            Err(error) => self.show("diff", vec![format!("could not start the job: {error}")]),
        }
    }

    /// Posts one query to the writer; the panel collects the reply.
    fn start_query(&mut self, op: QueryOp, title: String, store_input: &SyncSender<StoreOp>) {
        let (tx, rx) = mpsc::channel();
        let query = Query {
            op: op.clone(),
            reply: tx,
        };
        let sent = usize::from(store_input.send(StoreOp::Query(query)).is_ok());
        self.scroll = 0;
        self.panel = Panel {
            title,
            op,
            expected: sent,
            received: 0,
            results: Vec::new(),
            errors: Vec::new(),
            rx: (sent > 0).then_some(rx),
            lines: vec!["querying…".to_owned()],
            markers_only: false,
        };
    }
}

/// One in-flight or finished storage query.
#[derive(Debug)]
struct Panel {
    title: String,
    op: QueryOp,
    /// Replies expected (one per store block that accepted the query).
    expected: usize,
    received: usize,
    results: Vec<QueryReply>,
    errors: Vec<String>,
    rx: Option<Receiver<QueryOutcome>>,
    /// Keep only lifecycle markers from the events (`markers` command).
    markers_only: bool,
    /// Rendered result lines.
    lines: Vec<String>,
}

impl Panel {
    fn idle() -> Self {
        Self {
            title: "commands".to_owned(),
            op: QueryOp::Targets,
            expected: 0,
            received: 0,
            results: Vec::new(),
            errors: Vec::new(),
            rx: None,
            markers_only: false,
            lines: vec![
                "`:` opens the command line — every feature of the CLI and MCP:".to_owned(),
                "  help · targets · events · markers · series · situation · snapshots".to_owned(),
                "  snapshot · allocs · open · types · dominators · diff · path · analyze"
                    .to_owned(),
                "shortcuts: s snapshot · t targets · e events · p points".to_owned(),
                "queries run on the writer thread; they see flushed batches only".to_owned(),
            ],
        }
    }
}

/// The range of the storage panel's queries: the last hour up to now.
fn last_hour() -> std::ops::Range<Timestamp> {
    let end = Timestamp::now();
    Timestamp::from_nanos(end.as_nanos().saturating_sub(QUERY_RANGE_NS))..end
}

/// Collects the writer's reply; renders it into the panel's lines when it is in.
fn drain_panel(panel: &mut Panel) {
    let Some(rx) = &panel.rx else { return };
    while let Ok(outcome) = rx.try_recv() {
        panel.received += 1;
        match outcome {
            Ok(reply) => panel.results.push(reply),
            Err(error) => panel.errors.push(error),
        }
    }
    if panel.received < panel.expected {
        panel.lines = vec![format!("querying… ({}/{})", panel.received, panel.expected)];
        return;
    }
    panel.rx = None;
    let mut lines = finalize(&panel.op, &panel.results, panel.markers_only);
    for error in &panel.errors {
        lines.push(cap(&format!("storage error: {error}")));
    }
    if lines.is_empty() {
        lines.push("(nothing stored yet)".to_owned());
    }
    panel.lines = lines;
}

/// Merges the query's replies into display lines (one reply today; the merge keeps the
/// panel agnostic of how many readers answered).
fn finalize(op: &QueryOp, results: &[QueryReply], markers_only: bool) -> Vec<String> {
    match op {
        QueryOp::Targets => {
            let mut seen = std::collections::BTreeMap::new();
            for reply in results {
                let QueryReply::Targets(targets) = reply else {
                    continue;
                };
                for target in targets {
                    seen.entry(target.id.to_string())
                        .or_insert(target.first_seen);
                }
            }
            let mut lines = vec![format!("{} target(s)", seen.len())];
            for (id, first_seen) in seen {
                lines.push(cap(&format!("{id}  first seen {}", clock(first_seen))));
            }
            lines
        }
        QueryOp::Events { .. } => {
            let mut events: Vec<_> = results
                .iter()
                .filter_map(|reply| match reply {
                    QueryReply::Events(events) => Some(events.iter()),
                    _ => None,
                })
                .flatten()
                .filter(|event| !markers_only || MARKER_KINDS.contains(&event.kind.as_str()))
                .collect();
            events.sort_by_key(|event| event.ts);
            let mut lines = vec![format!("{} event(s) in range", events.len())];
            for event in events.iter().rev().take(20).rev() {
                let data = serde_json::to_string(&event.data).unwrap_or_default();
                lines.push(cap(&format!(
                    "{}  {}  {}",
                    clock(event.ts),
                    event.kind,
                    data
                )));
            }
            lines
        }
        QueryOp::Points { .. } => {
            let mut points: Vec<_> = results
                .iter()
                .filter_map(|reply| match reply {
                    QueryReply::Points(points) => Some(points.iter()),
                    _ => None,
                })
                .flatten()
                .collect();
            points.sort_by_key(|point| point.ts);
            if points.is_empty() {
                return Vec::new();
            }
            let min = points.iter().map(|p| p.value).fold(f64::INFINITY, f64::min);
            let max = points
                .iter()
                .map(|p| p.value)
                .fold(f64::NEG_INFINITY, f64::max);
            let last = points[points.len() - 1];
            let mut lines = vec![
                format!("{} point(s) in range", points.len()),
                cap(&format!(
                    "min {}  max {}  last {} @ {}",
                    bytes(min),
                    bytes(max),
                    bytes(last.value),
                    clock(last.ts)
                )),
                "latest:".to_owned(),
            ];
            for point in points.iter().rev().take(5).rev() {
                lines.push(cap(&format!(
                    "  {}  {}",
                    clock(point.ts),
                    bytes(point.value)
                )));
            }
            lines
        }
        QueryOp::Artifacts => {
            let mut artifacts: Vec<_> = results
                .iter()
                .filter_map(|reply| match reply {
                    QueryReply::Artifacts(artifacts) => Some(artifacts.iter()),
                    _ => None,
                })
                .flatten()
                .collect();
            artifacts.sort_by_key(|artifact| std::cmp::Reverse(artifact.ts));
            artifacts.dedup_by_key(|artifact| artifact.path.clone());
            let mut lines = vec![format!("{} artifact(s)", artifacts.len())];
            for artifact in artifacts {
                lines.push(cap(&format!(
                    "{}  {}  {} objects  {}  {}",
                    clock(artifact.ts),
                    artifact.path,
                    artifact.objects,
                    bytes(artifact.size_bytes as f64),
                    artifact.target,
                )));
            }
            lines
        }
        QueryOp::Situation { .. } => {
            let mut lines = Vec::new();
            for reply in results {
                if let QueryReply::Lines(rendered) = reply {
                    lines.extend(rendered.iter().cloned());
                }
            }
            lines
        }
    }
}

fn cap(line: &str) -> String {
    if line.chars().count() > LINE_CAP {
        let capped: String = line.chars().take(LINE_CAP - 1).collect();
        format!("{capped}…")
    } else {
        line.to_owned()
    }
}

/// One full redraw.
fn draw_frame(frame: &mut Frame, watch: &Watch, view: &mut ViewState) {
    let label = Style::default().add_modifier(Modifier::DIM);
    let chunks = Layout::vertical([
        Constraint::Length(1), // header
        Constraint::Min(8),    // charts
        Constraint::Length(3), // values
        Constraint::Min(6),    // gc log | storage panel
        Constraint::Length(1), // key help
    ])
    .split(frame.area());

    let state = watch.lock();
    let target = state.targets.get(view.focus).cloned();
    let focused = target.as_ref().and_then(|t| state.current.get(t));

    let header = match &target {
        Some(target) => format!(
            "mrwolf watch — {target} (target {}/{}) — up {} — ctrl-c/q to stop",
            view.focus + 1,
            state.targets.len(),
            uptime(watch.started().elapsed())
        ),
        None => format!(
            "mrwolf watch — waiting for targets… — up {}",
            uptime(watch.started().elapsed())
        ),
    };
    frame.render_widget(
        Paragraph::new(Span::styled(
            header,
            Style::default().add_modifier(Modifier::BOLD),
        )),
        chunks[0],
    );

    let Some(focused) = focused else {
        frame.render_widget(
            Paragraph::new(Span::styled("no telemetry yet", label)),
            chunks[1],
        );
        return;
    };

    let charts = Layout::horizontal([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(chunks[1]);
    let now_ns = Timestamp::now().as_nanos();
    // Chart data borrows from these vectors; they must outlive the render calls.
    let heap_data = chart_data(focused, now_ns, &HEAP_SERIES);
    let process_data = chart_data(focused, now_ns, &PROCESS_SERIES);
    frame.render_widget(
        chart(" GC heap (MiB) ", &HEAP_SERIES, &heap_data),
        charts[0],
    );
    frame.render_widget(
        chart(" process memory (MiB) ", &PROCESS_SERIES, &process_data),
        charts[1],
    );

    frame.render_widget(Paragraph::new(value_lines(focused, label)), chunks[2]);

    let bottom = Layout::horizontal([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(chunks[3]);
    let visible_gc = bottom[0].height.saturating_sub(2) as usize;
    let gc_items: Vec<ListItem> = focused
        .gc_log
        .iter()
        .rev()
        .take(visible_gc)
        .rev()
        .map(|entry| ListItem::new(entry.as_str()))
        .collect();
    let gc_block = Block::bordered().title(Span::styled(" recent GCs (UTC) ", label));
    if gc_items.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled("  (none yet)", label)).block(gc_block),
            bottom[0],
        );
    } else {
        frame.render_widget(List::new(gc_items).block(gc_block), bottom[0]);
    }

    let panel_height = bottom[1].height.saturating_sub(2) as usize;
    let max_scroll = view.panel.lines.len().saturating_sub(panel_height) as u16;
    view.scroll = view.scroll.min(max_scroll);
    let panel_lines: Vec<Line> = view
        .panel
        .lines
        .iter()
        .map(|line| Line::from(line.as_str()))
        .collect();
    frame.render_widget(
        Paragraph::new(panel_lines)
            .block(Block::bordered().title(Span::styled(
                format!(" output — {} ", view.panel.title),
                label,
            )))
            .scroll((view.scroll, 0)),
        bottom[1],
    );

    let footer = match &view.input {
        Some(input) => Line::from(vec![
            Span::styled(":", Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(input.clone()),
            Span::styled("▏", label),
        ]),
        None => Line::from(Span::styled(
            "Tab target · : command · s snapshot · t targets · e events · p points · ↑/↓ scroll · q quit",
            label,
        )),
    };
    frame.render_widget(Paragraph::new(footer), chunks[4]);
}

/// One chart series: legend name, color, metric, optional generation label.
type ChartSeries = (&'static str, Color, &'static str, Option<&'static str>);

/// The GC heap chart: `dotnet.gc.heap.size` per generation plus the heap-total counter.
const HEAP_SERIES: [ChartSeries; 6] = [
    ("gen0", Color::Gray, HEAP_SIZE, Some("gen0")),
    ("gen1", Color::Cyan, HEAP_SIZE, Some("gen1")),
    ("gen2", Color::Red, HEAP_SIZE, Some("gen2")),
    ("loh", Color::Yellow, HEAP_SIZE, Some("loh")),
    ("poh", Color::Magenta, HEAP_SIZE, Some("poh")),
    ("total", Color::White, HEAP_TOTAL, None),
];

/// The process memory chart.
const PROCESS_SERIES: [ChartSeries; 2] = [
    ("rss", Color::Green, RSS, None),
    ("private", Color::Blue, PRIVATE, None),
];

/// (seconds ago, MiB) points for every series of a chart, in `series` order.
fn chart_data(target: &TargetState, now_ns: i64, series: &[ChartSeries]) -> Vec<Vec<(f64, f64)>> {
    series
        .iter()
        .map(|(.., metric, generation)| {
            target
                .history(metric, *generation)
                .map(|history| {
                    history
                        .iter()
                        .map(|(ts, value)| ((*ts - now_ns) as f64 / 1e9, value / MIB))
                        .collect()
                })
                .unwrap_or_default()
        })
        .collect()
}

fn chart<'a>(
    title: &'static str,
    series: &[ChartSeries],
    data: &'a [Vec<(f64, f64)>],
) -> Chart<'a> {
    let y_max = data
        .iter()
        .flatten()
        .map(|(_, value)| *value)
        .fold(1.0_f64, f64::max)
        * 1.1;
    let datasets: Vec<Dataset> = series
        .iter()
        .zip(data)
        .filter(|(_, points)| !points.is_empty())
        .map(|((name, color, ..), points)| {
            Dataset::default()
                .name(*name)
                .marker(symbols::Marker::Braille)
                .graph_type(GraphType::Line)
                .style(Style::default().fg(*color))
                .data(points)
        })
        .collect();
    let axis_style = Style::default().fg(Color::DarkGray);
    Chart::new(datasets)
        .block(Block::bordered().title(title))
        .x_axis(
            Axis::default()
                .style(axis_style)
                .bounds([-(HISTORY as f64), 0.0])
                .labels(vec![Span::raw("-5m"), Span::raw("now")]),
        )
        .y_axis(
            Axis::default()
                .style(axis_style)
                .bounds([0.0, y_max])
                .labels(vec![Span::raw("0"), Span::raw(format!("{y_max:.0}"))]),
        )
}

/// The latest-values block: generation sizes, then the counter and process lines.
fn value_lines(target: &TargetState, label: Style) -> Vec<Line<'static>> {
    let mut gen_spans = vec![Span::styled("GC heap    ", label)];
    for generation in GENERATIONS {
        let value = target
            .latest(HEAP_SIZE, Some(generation))
            .map_or("—".to_owned(), bytes);
        gen_spans.push(Span::raw(format!("{generation} {value}   ")));
    }
    let committed = target.latest(COMMITTED, None).map_or("—".into(), bytes);
    let fragmentation = target
        .latest(FRAGMENTATION, None)
        .map_or("—".into(), |v| format!("{v:.0} %"));
    let alloc = target
        .latest(ALLOC_RATE, None)
        .map_or("—".into(), |v| format!("{:.1} MB/s", v / 1e6));
    let in_gc = target
        .latest(TIME_IN_GC, None)
        .map_or("—".into(), |v| format!("{v:.1} %"));
    let rss = target.latest(RSS, None).map_or("—".into(), bytes);
    let private = target.latest(PRIVATE, None).map_or("—".into(), bytes);
    let threads = target
        .latest(THREADS, None)
        .map_or("—".into(), |v| format!("{v:.0}"));
    vec![
        Line::from(gen_spans),
        Line::from(vec![
            Span::styled("committed ", label),
            Span::raw(format!("  {committed:>10}   fragmentation {fragmentation}")),
            Span::raw("   "),
            Span::styled("alloc rate", label),
            Span::raw(format!("  {alloc:>10}   time in GC {in_gc}")),
        ]),
        Line::from(vec![
            Span::styled("process   ", label),
            Span::raw(format!(
                "  rss {rss:>10}   private {private}   threads {threads}"
            )),
        ]),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;
    use std::collections::BTreeMap;
    use wolf_contract::{Event, Point};
    use wolf_storage::TargetInfo;

    fn target() -> TargetId {
        "pid:4812.1760843645@srv-a".parse().expect("valid target")
    }

    fn register_heap_total(watch: &Watch, target: &TargetId) {
        watch.tap(&StoreOp::Register {
            target: target.clone(),
            first_seen: Timestamp::from_nanos(1),
            descriptors: vec![SeriesDescriptor::new(
                target.clone(),
                HEAP_TOTAL,
                BTreeMap::new(),
                Unit::Bytes,
            )]
            .into_boxed_slice(),
        });
    }

    fn heap_total_point(target: &TargetId, ts: i64, value: f64) -> StoreOp {
        let descriptor =
            SeriesDescriptor::new(target.clone(), HEAP_TOTAL, BTreeMap::new(), Unit::Bytes);
        StoreOp::Point(Point {
            series: descriptor.id(),
            ts: Timestamp::from_nanos(ts),
            value,
        })
    }

    #[test]
    fn draw_shows_charts_and_panels() {
        let watch = Watch::new();
        register_heap_total(&watch, &target());
        for i in 0..10 {
            watch.tap(&heap_total_point(
                &target(),
                Timestamp::now().as_nanos() - (10 - i) * 1_000_000_000,
                (100 + i) as f64 * MIB,
            ));
        }
        let mut terminal = Terminal::new(TestBackend::new(120, 30)).expect("test backend");
        let mut view = ViewState::default();
        terminal
            .draw(|frame| draw_frame(frame, &watch, &mut view))
            .expect("draw");
        let buffer = terminal.backend().buffer();
        let mut text = String::new();
        for y in 0..buffer.area.height {
            for x in 0..buffer.area.width {
                text.push_str(buffer[(x, y)].symbol());
            }
            text.push('\n');
        }
        assert!(text.contains("mrwolf watch — pid:4812.1760843645@srv-a (target 1/1)"));
        assert!(text.contains("GC heap (MiB)"));
        assert!(text.contains("process memory (MiB)"));
        assert!(text.contains("recent GCs (UTC)"));
        assert!(text.contains("output"));
    }

    #[test]
    fn targets_finalize_dedups_across_replies() {
        let info = |id: &str, ts| TargetInfo {
            id: id.parse().expect("target"),
            first_seen: Timestamp::from_nanos(ts),
        };
        let results = vec![
            QueryReply::Targets(vec![info("pid:1.1@h", 10), info("pid:2.2@h", 20)]),
            QueryReply::Targets(vec![info("pid:2.2@h", 20), info("pid:3.3@h", 30)]),
        ];
        let lines = finalize(&QueryOp::Targets, &results, false);
        assert_eq!(lines[0], "3 target(s)");
        assert!(lines.iter().any(|l| l.starts_with("pid:3.3@h")));
    }

    #[test]
    fn events_finalize_sorts_and_limits() {
        let event = |ts| Event {
            ts: Timestamp::from_nanos(ts),
            target: target(),
            kind: "dotnet.gc".to_owned(),
            data: serde_json::json!({"pause_ms": 1.0})
                .as_object()
                .expect("object")
                .clone(),
        };
        let results = vec![
            QueryReply::Events(vec![event(30_000_000_000), event(10_000_000_000)]),
            QueryReply::Events(vec![event(20_000_000_000)]),
        ];
        let op = QueryOp::Events {
            target: target(),
            range: Timestamp::from_nanos(0)..Timestamp::from_nanos(100_000_000_000),
        };
        let lines = finalize(&op, &results, false);
        assert_eq!(lines[0], "3 event(s) in range");
        assert_eq!(lines.len(), 4);
        assert!(lines[1].contains("dotnet.gc"));
        // Ascending order after the merge: clock times increase.
        assert!(lines[1] < lines[2] && lines[2] < lines[3]);
    }

    #[test]
    fn points_finalize_summarizes() {
        let point = |ts, value| Point {
            series: wolf_contract::SeriesId(1),
            ts: Timestamp::from_nanos(ts),
            value,
        };
        let results = vec![
            QueryReply::Points(vec![point(10, 2.0 * MIB), point(30, 4.0 * MIB)]),
            QueryReply::Points(vec![point(20, 3.0 * MIB)]),
        ];
        let op = QueryOp::Points {
            series: wolf_contract::SeriesId(1),
            range: Timestamp::from_nanos(0)..Timestamp::from_nanos(100),
        };
        let lines = finalize(&op, &results, false);
        assert_eq!(lines[0], "3 point(s) in range");
        assert!(lines[1].contains("min 2.0 MiB"));
        assert!(lines[1].contains("max 4.0 MiB"));
    }

    #[test]
    fn empty_results_say_so() {
        let op = QueryOp::Points {
            series: wolf_contract::SeriesId(1),
            range: Timestamp::from_nanos(0)..Timestamp::from_nanos(100),
        };
        assert!(finalize(&op, &[], false).is_empty());
    }

    #[test]
    fn drain_job_moves_the_result_into_the_panel() {
        let (tx, rx) = mpsc::channel();
        let mut view = ViewState {
            job: Some(Job {
                title: "snapshot of pid:42.1@h".to_owned(),
                rx,
            }),
            ..ViewState::default()
        };
        // Nothing yet: the capture is still running.
        drain_job(&mut view);
        assert!(view.job.is_some());

        tx.send((
            "snapshot of 42: 10 objects".to_owned(),
            Some(PathBuf::from("/tmp/h_42_x.briefcase")),
        ))
        .expect("send");
        drain_job(&mut view);
        assert!(view.job.is_none());
        assert_eq!(
            view.panel.lines,
            vec!["snapshot of 42: 10 objects".to_owned()]
        );
        assert!(view.panel.title.contains("snapshot"));
        // The artifact became the default file of the analysis commands.
        assert_eq!(
            view.session_snapshots,
            vec![PathBuf::from("/tmp/h_42_x.briefcase")]
        );
    }
}
