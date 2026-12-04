//! The command executor behind the web dashboard: one place that runs every `:` command
//! the old TUI had (and the CLI/MCP expose). Commands either answer immediately
//! (help, metrics, parse errors), go through the writer as a storage query — the writer
//! owns the store file, so it is the only safe reader while the host runs — or start a
//! background job (heap snapshot, allocation sampling, `.briefcase` analysis) whose
//! result the dashboard polls.
//!
//! Everything here is blocking-but-short or offloaded: queries are answered in place by
//! the writer (milliseconds), jobs run on their own threads.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Mutex, MutexGuard, PoisonError};

use wolf_contract::{TargetId, Timestamp};

use serde_json::{Value, json};

use super::commands::{self, Command};
use super::{
    ALLOC_RATE, COMMITTED, FRAGMENTATION, GENERATIONS, HEAP_SIZE, HEAP_TOTAL, PRIVATE, RSS,
    THREADS, TIME_IN_GC, TargetState, Watch,
};
use crate::host::{CaptureResult, Captures};
use crate::writer::{Query, QueryOp, QueryReply, StoreOp};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Kinds worth a timeline marker (same list as the MCP `list_markers`).
const MARKER_KINDS: &[&str] = &[
    "target.attached",
    "target.detached",
    "session.started",
    "session.lost",
    "dotnet.snapshot.started",
    "dotnet.snapshot.finished",
    "dotnet.snapshot.failed",
];

/// What one command run produced.
#[derive(Debug)]
pub(crate) enum Reply {
    /// Lines to show, immediately.
    Lines { title: String, lines: Vec<String> },
    /// A background job started; poll [`Executor::job`] for its result.
    Job { id: u64, title: String },
}

/// A finished job's panel text and, for snapshots, the artifact path.
type JobDone = CaptureResult;

enum JobState {
    Running(Receiver<JobDone>),
    Done(JobDone),
}

/// Runs dashboard commands against the tapped state, the writer, and the job machinery.
pub(crate) struct Executor {
    watch: std::sync::Arc<Watch>,
    store_input: SyncSender<StoreOp>,
    captures: Captures,
    /// Snapshots taken this session, oldest first; the default files of the analysis
    /// commands (`open`, `diff`, …).
    session_snapshots: Mutex<Vec<PathBuf>>,
    jobs: Mutex<HashMap<u64, JobState>>,
    next_job: AtomicU64,
}

impl Executor {
    pub(crate) fn new(
        watch: std::sync::Arc<Watch>,
        store_input: SyncSender<StoreOp>,
        captures: Captures,
    ) -> Self {
        Self {
            watch,
            store_input,
            captures,
            session_snapshots: Mutex::new(Vec::new()),
            jobs: Mutex::new(HashMap::new()),
            next_job: AtomicU64::new(1),
        }
    }

    /// The live state for the dashboard's charts: per target the latest values, the
    /// charted histories (seconds ago, MiB), and the GC log.
    pub(crate) fn overview_json(&self) -> Value {
        let now_ns = Timestamp::now().as_nanos();
        let mib = 1024.0 * 1024.0;
        let state = self.watch.lock();
        let targets: Vec<Value> = state
            .targets
            .iter()
            .filter_map(|id| state.current.get(id).map(|t| (id, t)))
            .map(|(id, t)| {
                let history = |metric: &str, generation: Option<&str>| -> Vec<(f64, f64)> {
                    t.history(metric, generation)
                        .map(|history| {
                            history
                                .iter()
                                .map(|(ts, value)| ((*ts - now_ns) as f64 / 1e9, value / mib))
                                .collect()
                        })
                        .unwrap_or_default()
                };
                let mut heap_series = vec![json!({
                    "name": "total",
                    "points": history(HEAP_TOTAL, None),
                })];
                for generation in GENERATIONS {
                    heap_series.push(json!({
                        "name": generation,
                        "points": history(HEAP_SIZE, Some(generation)),
                    }));
                }
                json!({
                    "id": id.to_string(),
                    "latest": latest_json(t),
                    "heap": heap_series,
                    "process": [
                        { "name": "rss", "points": history(RSS, None) },
                        { "name": "private", "points": history(PRIVATE, None) },
                    ],
                    "gc_log": t.gc_log.iter().collect::<Vec<_>>(),
                })
            })
            .collect();
        json!({
            "uptime_secs": self.watch.started().elapsed().as_secs(),
            "targets": targets,
        })
    }

    /// The directory this session's snapshots land in.
    fn artifact_dir(&self) -> PathBuf {
        self.captures.out_dir().to_path_buf()
    }

    /// The focused target: the dashboard sends one explicitly; `None` means the first.
    fn target(&self, target: Option<&str>) -> Result<TargetId, String> {
        let state = self.watch.lock();
        match target {
            Some(text) => text
                .parse()
                .map_err(|error| format!("bad target {text:?}: {error}")),
            None => state
                .targets
                .first()
                .cloned()
                .ok_or_else(|| "no target yet — attach one first".to_owned()),
        }
    }

    /// Polls a job: `Some(None)` still running, `Some(Some(done))` finished. Finishing
    /// a snapshot records its artifact as a session snapshot.
    pub(crate) fn job(&self, id: u64) -> Option<Option<(String, Option<PathBuf>)>> {
        let mut jobs = lock(&self.jobs);
        let state = jobs.get_mut(&id)?;
        let JobState::Running(rx) = state else {
            return match jobs.remove(&id) {
                Some(JobState::Done(done)) => Some(Some(done)),
                _ => None,
            };
        };
        match rx.try_recv() {
            Ok(done) => {
                if let Some(path) = &done.1 {
                    lock(&self.session_snapshots).push(path.clone());
                }
                *state = JobState::Done(done);
                match jobs.remove(&id) {
                    Some(JobState::Done(done)) => Some(Some(done)),
                    _ => None,
                }
            }
            Err(mpsc::TryRecvError::Empty) => Some(None),
            Err(mpsc::TryRecvError::Disconnected) => {
                jobs.remove(&id);
                Some(Some(("job ended without a result".to_owned(), None)))
            }
        }
    }

    /// Runs one command line.
    pub(crate) fn run(&self, line: &str, target: Option<&str>) -> Reply {
        let command = match commands::parse(line) {
            Ok(command) => command,
            Err(error) => return lines("command", vec![error]),
        };
        match command {
            Command::Help => lines("help", commands::help_lines()),
            Command::Metrics => self.metrics(target),
            Command::Targets => self.query(QueryOp::Targets, "targets".to_owned()),
            Command::Events { minutes } => match self.target(target) {
                Ok(target) => self.query(
                    QueryOp::Events {
                        target: target.clone(),
                        range: minutes_range(minutes),
                    },
                    format!("events of {target} ({minutes} min)"),
                ),
                Err(error) => lines("events", vec![error]),
            },
            Command::Markers { minutes } => match self.target(target) {
                Ok(target) => self.query_filtered(
                    QueryOp::Events {
                        target: target.clone(),
                        range: minutes_range(minutes),
                    },
                    format!("markers of {target} ({minutes} min)"),
                    true,
                ),
                Err(error) => lines("markers", vec![error]),
            },
            Command::Series {
                metric,
                generation,
                minutes,
            } => match self.target(target) {
                Ok(target) => {
                    let series = {
                        let state = self.watch.lock();
                        state
                            .current
                            .get(&target)
                            .and_then(|t| t.series_id(&metric, generation.as_deref()))
                    };
                    match series {
                        Some(series) => self.query(
                            QueryOp::Points {
                                series,
                                range: minutes_range(minutes),
                            },
                            format!("series {metric} of {target} ({minutes} min)"),
                        ),
                        None => lines(
                            "series",
                            vec![format!(
                                "no tapped series {metric:?}{} for {target} — try `metrics`",
                                generation.map_or(String::new(), |g| format!(" ({g})"))
                            )],
                        ),
                    }
                }
                Err(error) => lines("series", vec![error]),
            },
            Command::Situation { minutes } => match self.target(target) {
                Ok(target) => self.query(
                    QueryOp::Situation {
                        target: target.clone(),
                        window_secs: minutes * 60,
                    },
                    format!("situation of {target} ({minutes} min)"),
                ),
                Err(error) => lines("situation", vec![error]),
            },
            Command::Snapshots => self.query(QueryOp::Artifacts, "snapshots".to_owned()),
            Command::Snapshot => match self.target(target) {
                Ok(target) => {
                    let title = format!("snapshot of {target}");
                    let rx = self.captures.start(target);
                    self.start_job(title, rx)
                }
                Err(error) => lines("snapshot", vec![error]),
            },
            Command::Allocs { seconds } => match self.target(target) {
                Ok(target) => {
                    let pid = target.pid();
                    let title = format!("allocs of {target} ({seconds} s)");
                    self.start_job(title, self.captures.start_allocs(pid, seconds))
                }
                Err(error) => lines("allocs", vec![error]),
            },
            Command::Open { file } => {
                self.file_job("open", file, move |file| commands::open_lines(&file, 15))
            }
            Command::Types {
                file,
                retained,
                top,
            } => self.file_job("types", file, move |file| {
                commands::types_lines(&file, retained, top)
            }),
            Command::Dominators { file, top } => self.file_job("dominators", file, move |file| {
                commands::dominators_lines(&file, top)
            }),
            Command::Analyze { file } => {
                self.file_job("analyze", file, move |file| commands::analyze_lines(&file))
            }
            Command::Path { file, type_name } => self.file_job("path", file, move |file| {
                commands::path_lines(&file, &type_name)
            }),
            Command::Diff { a, b, top } => self.diff_job(a, b, top),
        }
    }

    /// `metrics`: the target's tapped series and their latest values.
    fn metrics(&self, target: Option<&str>) -> Reply {
        let target = match self.target(target) {
            Ok(target) => target,
            Err(error) => return lines("metrics", vec![error]),
        };
        let state = self.watch.lock();
        let Some(current) = state.current.get(&target) else {
            return lines("metrics", vec![format!("no telemetry for {target} yet")]);
        };
        let mut rows: Vec<(&str, String, Option<f64>)> = current
            .series
            .iter()
            .map(|(id, (metric, labels))| {
                let generation = labels
                    .get("generation")
                    .map_or(String::new(), |g| format!(" [{g}]"));
                (metric.as_str(), generation, current.latest.get(id).copied())
            })
            .collect();
        rows.sort_by_key(|(metric, ..)| *metric);
        let mut out = vec![format!("tapped series of {target}")];
        for (metric, generation, latest) in rows {
            let value = latest.map_or("—".to_owned(), |v| format!("{v:.0}"));
            out.push(format!("{metric}{generation}  {value}"));
        }
        lines("metrics", out)
    }

    /// Posts one query to the writer and waits for the answer (answered in place
    /// between writes; it sees flushed batches only).
    fn query(&self, op: QueryOp, title: String) -> Reply {
        self.query_filtered(op, title, false)
    }

    /// One query, optionally keeping only lifecycle markers from the events.
    fn query_filtered(&self, op: QueryOp, title: String, markers_only: bool) -> Reply {
        let (tx, rx) = mpsc::channel();
        if self
            .store_input
            .send(StoreOp::Query(Query { op, reply: tx }))
            .is_err()
        {
            return lines("query", vec!["the store writer is not running".to_owned()]);
        }
        let reply = match rx.recv() {
            Ok(reply) => reply,
            Err(_) => {
                return lines(
                    "query",
                    vec!["the store writer dropped the query".to_owned()],
                );
            }
        };
        let lines = match reply {
            Ok(reply) => finalize(&reply, markers_only),
            Err(error) => vec![format!("storage error: {error}")],
        };
        Reply::Lines { title, lines }
    }

    /// Registers one background job and returns its id.
    fn start_job(&self, title: String, rx: Receiver<JobDone>) -> Reply {
        let id = self.next_job.fetch_add(1, Ordering::Relaxed);
        lock(&self.jobs).insert(id, JobState::Running(rx));
        Reply::Job { id, title }
    }

    /// Resolves an optional file argument against the session snapshots and the
    /// artifact directory.
    fn resolve(&self, file: Option<String>) -> Result<PathBuf, String> {
        match file {
            Some(arg) => commands::resolve_file(&arg, &self.artifact_dir()),
            None => lock(&self.session_snapshots)
                .last()
                .cloned()
                .ok_or_else(|| "no file given and no snapshot taken this session".to_owned()),
        }
    }

    /// Runs one `.briefcase` analysis command on a worker thread.
    fn file_job(
        &self,
        name: &str,
        file: Option<String>,
        run: impl FnOnce(PathBuf) -> Result<Vec<String>, String> + Send + 'static,
    ) -> Reply {
        let file = match self.resolve(file) {
            Ok(file) => file,
            Err(error) => return lines(name, vec![error]),
        };
        let title = format!("{name} {}", file.display());
        let (tx, rx) = mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name(format!("wolf-analysis-web-{name}"))
            .spawn(move || {
                let text = match run(file) {
                    Ok(lines) => lines.join("\n"),
                    Err(error) => error,
                };
                let _ = tx.send((text, None));
            });
        match spawned {
            Ok(_) => self.start_job(title, rx),
            Err(error) => lines(name, vec![format!("could not start the job: {error}")]),
        }
    }

    /// `diff`: the two files default to the session's two most recent snapshots.
    fn diff_job(&self, a: Option<String>, b: Option<String>, top: usize) -> Reply {
        let dir = self.artifact_dir();
        let recent = lock(&self.session_snapshots).clone();
        let resolve = |file: Option<String>, fallback: Option<&PathBuf>| match file {
            Some(arg) => commands::resolve_file(&arg, &dir),
            None => fallback
                .cloned()
                .ok_or_else(|| "no files given and fewer than two session snapshots".to_owned()),
        };
        let (file_a, file_b) = match (a, b) {
            (None, None) if recent.len() >= 2 => (
                Ok(recent[recent.len() - 2].clone()),
                Ok(recent[recent.len() - 1].clone()),
            ),
            (a, b) => (resolve(a, None), resolve(b, recent.last())),
        };
        let mut errors = Vec::new();
        if let Err(error) = &file_a {
            errors.push(error.clone());
        }
        if let Err(error) = &file_b {
            errors.push(error.clone());
        }
        if !errors.is_empty() {
            return lines("diff", errors);
        }
        let (Ok(file_a), Ok(file_b)) = (file_a, file_b) else {
            unreachable!("errors returned above");
        };
        let title = format!("diff {} → {}", file_a.display(), file_b.display());
        let (tx, rx) = mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name("wolf-analysis-web-diff".to_owned())
            .spawn(move || {
                let text = match commands::diff_lines(&file_a, &file_b, top) {
                    Ok(lines) => lines.join("\n"),
                    Err(error) => error,
                };
                let _ = tx.send((text, None));
            });
        match spawned {
            Ok(_) => self.start_job(title, rx),
            Err(error) => lines("diff", vec![format!("could not start the job: {error}")]),
        }
    }
}

/// An executor for tests: queries through it fail fast (nothing drains the channel),
/// but parsing and immediate answers work.
#[cfg(test)]
pub(crate) fn test_executor() -> std::sync::Arc<Executor> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let handle = runtime.handle().clone();
    std::mem::forget(runtime); // the handle must stay valid
    let (tx, _rx) = mpsc::sync_channel(8);
    let captures = crate::host::Captures::for_test(handle, tx.clone());
    std::sync::Arc::new(Executor::new(
        std::sync::Arc::new(Watch::new()),
        tx,
        captures,
    ))
}

fn lines(title: &str, lines: Vec<String>) -> Reply {
    Reply::Lines {
        title: title.to_owned(),
        lines,
    }
}

/// The range of a query: the last `minutes` up to now.
fn minutes_range(minutes: u64) -> std::ops::Range<Timestamp> {
    let end = Timestamp::now();
    Timestamp::from_nanos(
        end.as_nanos()
            .saturating_sub(minutes as i64 * 60 * 1_000_000_000),
    )..end
}

/// Renders one query reply into display lines.
fn finalize(reply: &QueryReply, markers_only: bool) -> Vec<String> {
    match reply {
        QueryReply::Targets(targets) => {
            let mut lines = vec![format!("{} target(s)", targets.len())];
            for target in targets {
                lines.push(format!(
                    "{}  first seen {}",
                    target.id,
                    super::clock(target.first_seen)
                ));
            }
            lines
        }
        QueryReply::Events(events) => {
            let events: Vec<_> = events
                .iter()
                .filter(|event| !markers_only || MARKER_KINDS.contains(&event.kind.as_str()))
                .collect();
            let mut lines = vec![format!("{} event(s) in range", events.len())];
            for event in events.iter().rev().take(20).rev() {
                let data = serde_json::to_string(&event.data).unwrap_or_default();
                lines.push(format!(
                    "{}  {}  {}",
                    super::clock(event.ts),
                    event.kind,
                    data
                ));
            }
            lines
        }
        QueryReply::Points(points) => {
            if points.is_empty() {
                return vec!["no points in range".to_owned()];
            }
            let min = points.iter().map(|p| p.value).fold(f64::INFINITY, f64::min);
            let max = points
                .iter()
                .map(|p| p.value)
                .fold(f64::NEG_INFINITY, f64::max);
            let last = points[points.len() - 1];
            let mut lines = vec![
                format!("{} point(s) in range", points.len()),
                format!(
                    "min {}  max {}  last {} @ {}",
                    super::bytes(min),
                    super::bytes(max),
                    super::bytes(last.value),
                    super::clock(last.ts)
                ),
                "latest:".to_owned(),
            ];
            for point in points.iter().rev().take(5).rev() {
                lines.push(format!(
                    "  {}  {}",
                    super::clock(point.ts),
                    super::bytes(point.value)
                ));
            }
            lines
        }
        QueryReply::Artifacts(artifacts) => {
            let mut lines = vec![format!("{} artifact(s)", artifacts.len())];
            for artifact in artifacts {
                lines.push(format!(
                    "{}  {}  {} objects  {}  {}",
                    super::clock(artifact.ts),
                    artifact.path,
                    artifact.objects,
                    super::bytes(artifact.size_bytes as f64),
                    artifact.target,
                ));
            }
            lines
        }
        QueryReply::Lines(rendered) => rendered.clone(),
    }
}

/// The latest-values strip of one target.
fn latest_json(t: &TargetState) -> Value {
    let mut generations = serde_json::Map::new();
    for generation in GENERATIONS {
        if let Some(value) = t.latest(HEAP_SIZE, Some(generation)) {
            generations.insert(generation.to_owned(), json!(value));
        }
    }
    json!({
        "generations": generations,
        "heap_total": t.latest(HEAP_TOTAL, None),
        "committed": t.latest(COMMITTED, None),
        "fragmentation": t.latest(FRAGMENTATION, None),
        "alloc_rate": t.latest(ALLOC_RATE, None),
        "time_in_gc": t.latest(TIME_IN_GC, None),
        "rss": t.latest(RSS, None),
        "private": t.latest(PRIVATE, None),
        "threads": t.latest(THREADS, None),
    })
}
