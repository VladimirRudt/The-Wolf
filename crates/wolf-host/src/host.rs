//! Wiring and lifecycle: open the store, spawn the writer and sampler threads, attach
//! every pid (one session thread each), supervise, and shut everything down gracefully.
//! Shutdown is drain-based: stopping the sessions ends the session threads, the sampler
//! and the host drop their writer senders, and the writer flushes what is left.
//!
//! Threading (`docs/architecture.md` D13): one `wolf-session-<pid>` thread per target,
//! one `wolf-process` sampler thread, one `wolf-store` writer thread, plus the
//! `wolf-runtime` thread driving tokio for request/response commands. The main thread
//! attaches, then only supervises.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wolf_contract::{Command, CommandId, CommandStatus, TargetId, Timestamp};
use wolf_ipc::{DiagnosticsClient, SessionId};
use wolf_storage::{STORAGE_FILE, Store};

use crate::attach::{Attached, attach, target_id, telemetry_session_config};
use crate::producers::session::{SessionTarget, TargetFlags, run_session};
use crate::producers::{SessionStats, SessionStatsSnapshot};
use crate::sampler::{ProcessIn, ProcessTarget, Sampler};
use crate::snapshot::{SnapshotLimits, SnapshotManager, unknown_types_warning};
use crate::stats::{HostStats, HostStatsSnapshot};
use crate::telemetry::SelfTelemetry;
use crate::watch::Watch;
use crate::writer::{StoreOp, Writer, WriterConfig};
use crate::{Error, Result};

/// Attach messages the sampler queues behind; attaches are rare, so this stays small.
const SAMPLER_RING: usize = 64;

#[derive(Debug, Clone)]
pub struct HostConfig {
    /// Store directory; the store file `storage.duckdb` lives inside it.
    pub db_dir: PathBuf,
    pub pids: Vec<u32>,
    /// Batches land in storage this often.
    pub flush_interval: Duration,
    /// OS memory sampling cadence.
    pub sample_interval: Duration,
    /// Thread count every Nth sample (expensive on Windows).
    pub threads_every_samples: u32,
    /// Self-telemetry report cadence.
    pub report_interval: Duration,
    /// Input queue slots of the writer thread (points and events, ~40 B per slot).
    /// A full queue blocks the producers — the backpressure point (D13).
    pub store_ring: usize,
    /// Render the live terminal view (`mrwolf watch`, P1-9) instead of the console
    /// report: charts, a GC log, and a storage-query panel over the tapped writer.
    pub watch: bool,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            db_dir: PathBuf::from("wolf.db"),
            pids: Vec::new(),
            flush_interval: Duration::from_secs(1),
            sample_interval: Duration::from_secs(1),
            threads_every_samples: 60,
            report_interval: Duration::from_secs(60),
            store_ring: 8192,
            watch: false,
        }
    }
}

/// What one run did; printed by the CLI.
#[derive(Debug)]
pub struct HostReport {
    pub attached: usize,
    pub detached: usize,
    pub uptime: Duration,
    pub storage: HostStatsSnapshot,
    pub sources: SessionStatsSnapshot,
    pub sample_errors: u64,
}

/// One running target: what the host needs at stop time.
struct TargetCtx {
    pid: u32,
    client: DiagnosticsClient,
    session_id: SessionId,
    flags: TargetFlags,
    stats: Arc<SessionStats>,
    source: JoinHandle<()>,
}

/// Heap-snapshot triggers from the watch view's `s` key: one shared manager so the
/// §6.1 safety limits police every trigger, the tokio handle for IPC, and the artifact
/// directory. Each capture runs on its own thread (it blocks for seconds); the view
/// polls the returned channel for the one-line result, and the lifecycle events go to
/// the writer like the snapshot CLI's `--db` path does.
pub(crate) struct Captures {
    manager: std::sync::Arc<std::sync::Mutex<SnapshotManager>>,
    handle: tokio::runtime::Handle,
    out_dir: PathBuf,
    writer_tx: SyncSender<StoreOp>,
}

/// What a view-triggered snapshot produced: the panel text and, on success, the
/// artifact's full path (the view offers it as the default file for the analysis
/// commands).
pub(crate) type CaptureResult = (String, Option<PathBuf>);

impl Captures {
    /// The directory this session's snapshots land in (the view resolves its file
    /// arguments against it).
    pub(crate) fn out_dir(&self) -> &std::path::Path {
        &self.out_dir
    }

    /// Starts one capture of `target`; the channel yields the result exactly once.
    pub(crate) fn start(&self, target: TargetId) -> mpsc::Receiver<CaptureResult> {
        let (tx, rx) = mpsc::channel();
        let pid = target.pid();
        let manager = std::sync::Arc::clone(&self.manager);
        let handle = self.handle.clone();
        let out_dir = self.out_dir.clone();
        let writer_tx = self.writer_tx.clone();
        let command = Command {
            command_id: CommandId(format!("tui-{}", Timestamp::now().as_nanos())),
            target,
            name: wolf_dotnet::COMMAND_HEAP_SNAPSHOT.to_owned(),
            reason: "tui snapshot".to_owned(),
            params: Default::default(),
        };
        let fallback = tx.clone();
        let spawned = std::thread::Builder::new()
            .name(format!("wolf-snapshot-tui-{pid}"))
            .spawn(move || {
                let report = manager
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .execute(&command, pid, &out_dir, &handle);
                for event in &report.events {
                    let _ = writer_tx.send(StoreOp::Event(event.clone()));
                }
                let artifact = match report.result.status {
                    CommandStatus::Done => report
                        .artifact
                        .as_ref()
                        .map(|artifact| out_dir.join(&artifact.path)),
                    _ => None,
                };
                let _ = tx.send((describe(&report, pid, &out_dir), artifact));
            });
        if let Err(error) = spawned {
            let _ = fallback.send((format!("could not start the capture thread: {error}"), None));
        }
        rx
    }

    /// Starts one allocation-sampling run of `pid` for `seconds` (P3-2); the channel
    /// yields the formatted report ([`crate::format_capture`]) exactly once. The
    /// sampling session is separate from the telemetry session, which is unaffected.
    pub(crate) fn start_allocs(&self, pid: u32, seconds: u64) -> mpsc::Receiver<CaptureResult> {
        let (tx, rx) = mpsc::channel();
        let handle = self.handle.clone();
        let fallback = tx.clone();
        let spawned = std::thread::Builder::new()
            .name(format!("wolf-allocs-tui-{pid}"))
            .spawn(move || {
                let text = match crate::capture_allocs(pid, Duration::from_secs(seconds), &handle) {
                    Ok(capture) => crate::format_capture(&capture, 15).join("\n"),
                    Err(error) => format!("allocs {pid}: {error}"),
                };
                let _ = tx.send((text, None));
            });
        if let Err(error) = spawned {
            let _ = fallback.send((
                format!("could not start the sampling thread: {error}"),
                None,
            ));
        }
        rx
    }
}

/// The result line for the panel, with the artifact path and the type-loss warning.
fn describe(report: &crate::SnapshotReport, pid: u32, out_dir: &std::path::Path) -> String {
    match report.result.status {
        CommandStatus::Done => {
            let artifact = report.artifact.as_ref().expect("done carries the row");
            let mut line = format!(
                "snapshot of {pid}: {} objects, pause {:.1} ms\n{}",
                artifact.objects,
                artifact.pause_ms,
                out_dir.join(&artifact.path).display(),
            );
            if let Some(warning) = unknown_types_warning(report) {
                line.push_str(&format!("\nwarning: {warning}"));
            }
            line
        }
        CommandStatus::Rejected | CommandStatus::Failed => {
            let status = match report.result.status {
                CommandStatus::Rejected => "rejected",
                _ => "failed",
            };
            format!(
                "snapshot {status}: {}",
                report
                    .result
                    .message
                    .as_deref()
                    .unwrap_or("no reason given")
            )
        }
    }
}

/// Attaches, collects, and shuts down. Blocks until every target detaches or ctrl-c.
pub fn run(config: &HostConfig) -> Result<HostReport> {
    let started = Instant::now();
    let stats = Arc::new(HostStats::default());

    // The host watches itself (D11): registered like any other target, fed straight
    // into the writer like any upstream thread.
    let self_telemetry = SelfTelemetry::new(target_id(std::process::id())?);

    // The watch view (P1-9): a tap on the writer — the data path's fan-in point, so one
    // tap covers every target — plus a clone of the writer input for the view's storage
    // queries. The host's own self-telemetry target is excluded.
    let watch = config
        .watch
        .then(|| Arc::new(Watch::new().excluding(self_telemetry.target().clone())));

    // The writer: single owner of the store file.
    let store = Store::open(config.db_dir.join(STORAGE_FILE))?;
    let (writer_tx, writer_rx) = mpsc::sync_channel::<StoreOp>(config.store_ring);
    let writer = Writer::new(
        store,
        Arc::clone(&stats),
        WriterConfig {
            flush_interval: config.flush_interval,
        },
    )
    .with_watch(watch.clone());
    let writer_handle = std::thread::Builder::new()
        .name("wolf-store".into())
        .spawn(move || writer.run(writer_rx))?;

    // The sampler: OS memory of every live target on its own cadence.
    let (sampler_tx, sampler_rx) = mpsc::sync_channel::<ProcessIn>(SAMPLER_RING);
    let sampler = Sampler::new(
        config.sample_interval,
        config.threads_every_samples,
        Arc::clone(&stats),
    );
    let sampler_handle = std::thread::Builder::new()
        .name("wolf-process".into())
        .spawn({
            let tx = writer_tx.clone();
            move || sampler.run(sampler_rx, tx)
        })?;

    let self_tx = writer_tx.clone();
    let _ = self_tx.send(self_telemetry_register(&self_telemetry));

    // tokio is for request/response commands only (D13); the data path stays on plain
    // threads. A driver thread keeps the runtime alive and turns ctrl-c into a flag.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let handle = runtime.handle().clone();
    let shutdown = Arc::new(AtomicBool::new(false));
    std::thread::Builder::new()
        .name("wolf-runtime".into())
        .spawn({
            let shutdown = Arc::clone(&shutdown);
            move || {
                runtime.block_on(async move {
                    let _ = tokio::signal::ctrl_c().await;
                    shutdown.store(true, Ordering::SeqCst);
                    // Park: the runtime must outlive the producers for stop_session.
                    std::future::pending::<()>().await
                });
            }
        })?;

    // Attach every pid; failures are reported and skipped.
    let mut ctxs = Vec::new();
    for &pid in &config.pids {
        match start_target(pid, &handle, &sampler_tx, &writer_tx, &stats) {
            Ok(ctx) => ctxs.push(ctx),
            Err(error) => eprintln!("mrwolf: pid {pid}: {error}"),
        }
    }
    if ctxs.is_empty() {
        return Err(Error::NoTargets);
    }

    // The watch view's snapshot trigger (the `s` key): captures block for seconds, so
    // each runs on its own thread; the shared manager polices the §6.1 limits.
    let captures = config.watch.then(|| Captures {
        manager: std::sync::Arc::new(std::sync::Mutex::new(SnapshotManager::new(
            SnapshotLimits::default(),
        ))),
        handle: handle.clone(),
        out_dir: std::env::temp_dir(),
        writer_tx: writer_tx.clone(),
    });

    supervise(
        config,
        &stats,
        &writer_handle,
        &sampler_handle,
        &ctxs,
        &handle,
        &shutdown,
        &self_telemetry,
        &self_tx,
        watch.as_deref(),
        &writer_tx,
        captures.as_ref(),
    );

    // Session threads are done (supervise waits for them). End the sampler, then drop
    // every writer sender: the writer drains what is left and flushes once more.
    drop(sampler_tx);
    let sampler_ok = sampler_handle.join().is_ok();
    if !sampler_ok {
        eprintln!("mrwolf: process sampler thread panicked");
    }
    drop(self_tx);
    drop(writer_tx);

    let mut first_error = None;
    match writer_handle.join() {
        Ok(mut writer) => {
            if let Some(error) = writer.take_error() {
                eprintln!("mrwolf: writer failed: {error}");
                first_error = Some(error);
            }
        }
        Err(_) => eprintln!("mrwolf: writer thread panicked"),
    }
    let attached = ctxs.len();
    let detached = ctxs
        .iter()
        .filter(|ctx| ctx.flags.detached.load(Ordering::Relaxed))
        .count();
    let sources = SessionStatsSnapshot::total(ctxs.iter().map(|ctx| ctx.stats.snapshot()));
    for ctx in ctxs {
        if ctx.source.join().is_err() {
            eprintln!("mrwolf: pid {}: session thread panicked", ctx.pid);
        }
    }
    let storage = stats.snapshot();
    let report = HostReport {
        attached,
        detached,
        uptime: started.elapsed(),
        storage,
        sources,
        sample_errors: storage.sample_errors,
    };
    match first_error {
        Some(error) => Err(error),
        None => Ok(report),
    }
}

fn self_telemetry_register(self_telemetry: &SelfTelemetry) -> StoreOp {
    StoreOp::Register {
        target: self_telemetry.target().clone(),
        first_seen: Timestamp::now(),
        descriptors: self_telemetry.descriptors().to_vec().into_boxed_slice(),
    }
}

/// Attaches one pid: tells the sampler to watch it, opens the telemetry session, spawns
/// the session thread. The thread registers the target with the writer itself (FIFO:
/// its registration precedes its points).
fn start_target(
    pid: u32,
    handle: &tokio::runtime::Handle,
    sampler_tx: &SyncSender<ProcessIn>,
    writer_tx: &SyncSender<StoreOp>,
    host_stats: &Arc<HostStats>,
) -> Result<TargetCtx> {
    let Attached {
        client,
        info,
        id,
        gc,
        ec,
    } = attach(pid, handle)?;
    let flags = TargetFlags::new();
    let first_seen = Timestamp::now();
    if sampler_tx
        .send(ProcessIn::Attach(Box::new(ProcessTarget::new(
            id.clone(),
            first_seen,
            pid,
            Arc::clone(&flags.active),
        ))))
        .is_err()
    {
        return Err(Error::Channel("process sampler is not running".into()));
    }
    let session = match client.start_session(&telemetry_session_config()) {
        Ok(session) => session,
        Err(error) => {
            let target = SessionTarget::new(id, first_seen, gc, ec, flags.clone());
            let _ = writer_tx
                .send(target.attach_failed_event(&format!("session failed to start: {error}")));
            return Err(Error::Ipc(error));
        }
    };
    let session_id = session.id();
    let stats = Arc::new(SessionStats::default());
    let source = std::thread::Builder::new()
        .name(format!("wolf-session-{pid}"))
        .spawn({
            let stats = Arc::clone(&stats);
            let tx = writer_tx.clone();
            let flags = flags.clone();
            let host_stats = Arc::clone(host_stats);
            move || {
                run_session(
                    session,
                    session_id,
                    SessionTarget::new(id, first_seen, gc, ec, flags),
                    info,
                    tx,
                    stats,
                    host_stats,
                )
            }
        })?;
    Ok(TargetCtx {
        pid,
        client,
        session_id,
        flags,
        stats,
        source,
    })
}

/// The supervision loop: report on cadence, and start shutdown when ctrl-c arrives, when
/// every target has detached, or when a worker thread died. Shutdown order matters:
/// session threads must be finished before the writer senders drop, so no record is
/// ever left undrained. In watch mode the loop renders the live view and handles its
/// keys instead of printing the report line; the terminal is restored when the view
/// drops.
#[allow(clippy::too_many_arguments)]
fn supervise(
    config: &HostConfig,
    stats: &Arc<HostStats>,
    writer_handle: &JoinHandle<Writer<Store>>,
    sampler_handle: &JoinHandle<Sampler>,
    ctxs: &[TargetCtx],
    handle: &tokio::runtime::Handle,
    shutdown: &Arc<AtomicBool>,
    self_telemetry: &SelfTelemetry,
    self_tx: &SyncSender<StoreOp>,
    watch: Option<&Watch>,
    store_input: &SyncSender<StoreOp>,
    captures: Option<&Captures>,
) {
    /// Frame cadence of the watch view; the report line cadence stays `report_interval`.
    const FRAME: Duration = Duration::from_millis(500);
    // Entering the view can fail (no terminal); fall back to the report line then.
    let mut view = match watch {
        Some(_) => match crate::watch::view::View::enter() {
            Ok(view) => Some(view),
            Err(error) => {
                eprintln!(
                    "mrwolf: no terminal for the watch view ({error}); using the report line"
                );
                None
            }
        },
        None => None,
    };
    let mut view_state = view
        .as_ref()
        .map(|_| crate::watch::view::ViewState::default());
    let mut next_frame = Instant::now();
    let mut next_report = Instant::now() + config.report_interval;
    let mut stopping = false;
    loop {
        let now = Instant::now();
        if let (Some(view), Some(view_state), Some(watch)) =
            (view.as_mut(), view_state.as_mut(), watch)
        {
            view_state.handle_input(watch, store_input, shutdown, captures);
            if now >= next_frame {
                view.draw(watch, view_state);
                next_frame = now + FRAME;
            }
        }
        if now >= next_report {
            report(ctxs, stats, self_telemetry, self_tx, view.is_none());
            next_report = now + config.report_interval;
        }
        let worker_died = writer_handle.is_finished() || sampler_handle.is_finished();
        if !stopping
            && (shutdown.load(Ordering::Relaxed)
                || worker_died
                || ctxs
                    .iter()
                    .all(|ctx| ctx.flags.detached.load(Ordering::Relaxed)))
        {
            stopping = true;
            if view.is_none() {
                // In watch mode the line would land on the alternate screen and vanish.
                println!("mrwolf: stopping sessions...");
            }
            stop_sessions(ctxs, handle);
        }
        if stopping && ctxs.iter().all(|ctx| ctx.source.is_finished()) {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// One report tick: self-telemetry into the writer, then — unless the watch view owns
/// the screen — the console line.
fn report(
    ctxs: &[TargetCtx],
    stats: &Arc<HostStats>,
    self_telemetry: &SelfTelemetry,
    self_tx: &SyncSender<StoreOp>,
    console: bool,
) {
    let totals = SessionStatsSnapshot::total(ctxs.iter().map(|ctx| ctx.stats.snapshot()));
    let rss = wolf_process::sample(std::process::id())
        .map(|sample| sample.rss)
        .unwrap_or(0);
    for point in self_telemetry.points(Timestamp::now(), &totals, rss) {
        let _ = self_tx.send(StoreOp::Point(point));
    }
    if !console {
        return;
    }
    let written = stats.snapshot();
    println!(
        "mrwolf: targets={} events={} dropped={} bytes={} written={}p/{}e skipped={}",
        ctxs.iter()
            .filter(|ctx| !ctx.flags.detached.load(Ordering::Relaxed))
            .count(),
        totals.events,
        totals.dropped,
        totals.bytes,
        written.points_written,
        written.events_written,
        written.counters_skipped,
    );
}

/// Stops every live session; the runtime flushes and closes the stream, so the session
/// thread sees end of stream and finishes what it has (graceful detach, P1-8).
fn stop_sessions(ctxs: &[TargetCtx], handle: &tokio::runtime::Handle) {
    for ctx in ctxs {
        // Mark first: the clean end that follows reports "stopped", not "exited".
        ctx.flags.detaching.store(true, Ordering::Relaxed);
        if ctx.flags.detached.load(Ordering::Relaxed) {
            continue;
        }
        if let Err(error) = handle.block_on(ctx.client.stop_session(ctx.session_id)) {
            eprintln!("mrwolf: pid {}: stop_session failed: {error}", ctx.pid);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wolf_contract::{ArtifactRef, CommandResult, Event};
    use wolf_dotnet::{EVENT_SNAPSHOT_FINISHED, EVENT_SNAPSHOT_STARTED};

    fn report(
        status: CommandStatus,
        message: Option<String>,
        events: Vec<Event>,
        with_artifact: bool,
    ) -> crate::SnapshotReport {
        crate::SnapshotReport {
            result: CommandResult {
                command_id: CommandId("c-1".into()),
                status,
                artifact: with_artifact.then(|| ArtifactRef {
                    kind: "briefcase".to_owned(),
                    path: "h_42_x.briefcase".to_owned(),
                }),
                message,
            },
            events,
            artifact: with_artifact.then(|| wolf_storage::ArtifactRow {
                path: "h_42_x.briefcase".to_owned(),
                kind: "briefcase".to_owned(),
                target: "pid:42.1@h".parse().expect("target"),
                ts: Timestamp::now(),
                command_id: Some("c-1".to_owned()),
                reason: "test".to_owned(),
                size_bytes: 1_000,
                objects: 1_000,
                pause_ms: 12.5,
            }),
        }
    }

    fn snapshot_events(objects: u64, unknown: u64) -> Vec<Event> {
        let event = |kind: &str, data: serde_json::Value| Event {
            ts: Timestamp::now(),
            target: "pid:42.1@h".parse().expect("target"),
            kind: kind.to_owned(),
            data: data.as_object().expect("object").clone(),
        };
        vec![
            event(EVENT_SNAPSHOT_STARTED, serde_json::json!({})),
            event(
                EVENT_SNAPSHOT_FINISHED,
                serde_json::json!({ "objects": objects, "unknown_types": unknown }),
            ),
        ]
    }

    #[test]
    fn describe_done_shows_counts_path_and_the_type_warning() {
        let report = report(CommandStatus::Done, None, snapshot_events(1_000, 950), true);
        let line = describe(&report, 42, &std::path::PathBuf::from("/tmp"));
        assert!(line.contains("1000 objects"));
        assert!(line.contains("h_42_x.briefcase"));
        assert!(line.contains("warning: 950 of 1000 objects have unknown types"));
    }

    #[test]
    fn describe_done_without_losses_has_no_warning() {
        let report = report(CommandStatus::Done, None, snapshot_events(1_000, 0), true);
        assert!(!describe(&report, 42, &std::path::PathBuf::from("/tmp")).contains("warning"));
    }

    #[test]
    fn describe_rejected_and_failed_show_the_reason() {
        let rejected = report(
            CommandStatus::Rejected,
            Some("min_interval_s not elapsed (10 s left)".into()),
            Vec::new(),
            false,
        );
        assert_eq!(
            describe(&rejected, 42, &std::path::PathBuf::from("/tmp")),
            "snapshot rejected: min_interval_s not elapsed (10 s left)"
        );
        let failed = report(
            CommandStatus::Failed,
            Some("block gap in the dump stream".into()),
            Vec::new(),
            false,
        );
        assert_eq!(
            describe(&failed, 42, &std::path::PathBuf::from("/tmp")),
            "snapshot failed: block gap in the dump stream"
        );
    }
}
