//! One-shot heap-dump capture (P2-1, `docs/collector-dotnet.md` §6.2): flush the type
//! table, open the dump session on its own thread, spool the heap walk as it streams,
//! and stop at the dump GC's end. The telemetry session is untouched — the dump is a
//! second, independent EventPipe session. On any failure the spool is deleted: never
//! leave a partial snapshot (§8).
//!
//! Deadlines (`dotnet-gcdump`): dump data must appear within ~5 s (otherwise there is no
//! heap to dump), and the whole capture within ~30 s. The read itself blocks, so the
//! deadlines live in the caller: the capture thread reports progress through shared
//! flags, and a timeout stops the session, which ends the thread's stream.
//!
//! [`SnapshotManager`] (P2-4, §6.1) is the command path: it enforces the safety limits
//! (min interval per target, concurrency, free disk space), runs capture + `.briefcase`
//! build, and returns the contract's [`CommandResult`] plus the snapshot lifecycle
//! events and the artifact-index row. It owns no storage: the caller routes the events
//! and the row to the writer (or to a store it opened itself, as the CLI does).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use wolf_briefcase::{
    BuildInfo, SpoolCcw, SpoolDependentHandle, SpoolEdge, SpoolGenerationRange, SpoolNode,
    SpoolRcw, SpoolRecord, SpoolRootEdge, SpoolStaticVar, SpoolType, SpoolWriter,
    briefcase_file_name, build_briefcase,
};
use wolf_contract::Timestamp;
use wolf_dotnet::{CaptureItem, HeapDumpCapture, HeapDumpEvent};
use wolf_ipc::DiagnosticsClient;
use wolf_nettrace::NettraceParser;

use crate::attach::{attach, heap_dump_session_config, host_name, type_flush_session_config};
use crate::{Error, Result};

/// `dotnet-gcdump`: assume there is no heap if no dump data arrives within 5 s.
const FIRST_DATA: Duration = Duration::from_secs(5);
/// `dotnet-gcdump`'s default overall capture timeout.
const OVERALL: Duration = Duration::from_secs(30);

/// What one capture produced. The spool holds the raw heap; the build (P2-2) reads it.
#[derive(Debug)]
pub struct SnapshotOutcome {
    pub spool_path: PathBuf,
    /// The induced dump GC's number.
    pub gc_number: u32,
    /// What the snapshot cost the app: the dump GC's pause.
    pub pause_ns: i64,
    pub types: u64,
    pub nodes: u64,
    pub edges: u64,
    pub roots: u64,
    /// Dump events we couldn't read (skipped and counted, ground rule 4).
    pub unreadable: u64,
}

/// Captures one heap dump of `pid` into a spool file in `out_dir`. Blocks for the whole
/// capture (up to [`OVERALL`]); the telemetry session, if any, is unaffected.
pub fn capture_heap_dump(
    pid: u32,
    out_dir: &Path,
    handle: &tokio::runtime::Handle,
) -> Result<SnapshotOutcome> {
    let attached = attach(pid, handle)?;
    flush_type_table(&attached.client)?;
    let session = attached.client.start_session(&heap_dump_session_config())?;
    let session_id = session.id();
    let spool_path = out_dir.join(format!(
        "{}_{}_{}.spool",
        host_name(),
        pid,
        Timestamp::now().as_nanos()
    ));

    let saw_data = Arc::new(AtomicBool::new(false));
    let (done_tx, done_rx) = mpsc::channel();
    let capture_handle = std::thread::Builder::new()
        .name(format!("wolf-snapshot-{pid}"))
        .spawn({
            let saw_data = Arc::clone(&saw_data);
            let spool_path = spool_path.clone();
            move || capture_thread(session, &spool_path, saw_data, done_tx)
        })?;

    let started = Instant::now();
    let outcome = loop {
        match done_rx.recv_timeout(Duration::from_millis(100)) {
            Ok(outcome) => break outcome,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if started.elapsed() > OVERALL {
                    break Err(Error::Snapshot("timed out waiting for the dump GC".into()));
                }
                if !saw_data.load(Ordering::Relaxed) && started.elapsed() > FIRST_DATA {
                    break Err(Error::Snapshot(
                        "no heap dump data within 5 s; assuming no .NET heap".into(),
                    ));
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                break Err(Error::Channel("snapshot thread is gone".into()));
            }
        }
    };
    // Stop the session whatever happened: on success the dump is complete, on failure
    // the capture thread's stream must end so it can be joined.
    let _ = handle.block_on(attached.client.stop_session(session_id));
    let _ = capture_handle.join();

    match outcome {
        Ok(outcome) => Ok(outcome),
        Err(error) => {
            // Never leave a partial snapshot behind (§8).
            let _ = std::fs::remove_file(&spool_path);
            Err(error)
        }
    }
}

/// §6.2, step 0: a short sample-profiler session makes the runtime flush its type
/// table, so the dump's `BulkType` events carry complete names.
fn flush_type_table(client: &DiagnosticsClient) -> Result<()> {
    let mut session = client.start_session(&type_flush_session_config())?;
    // One event is enough; the read blocks until the runtime emits it.
    let mut buf = [0u8; 4096];
    let _ = session.read_chunk(&mut buf)?;
    // No stop_session: the profiler stream is chatty and nobody drains it, so a stop
    // would block the runtime flushing it. Dropping the connection ends the session.
    Ok(())
}

/// The capture thread: read, decode, spool. Sends the outcome exactly once.
fn capture_thread(
    mut session: wolf_ipc::EventSession,
    spool_path: &Path,
    saw_data: Arc<AtomicBool>,
    done: mpsc::Sender<Result<SnapshotOutcome>>,
) {
    let _ = done.send(run_capture(&mut session, spool_path, &saw_data));
}

fn run_capture(
    session: &mut wolf_ipc::EventSession,
    spool_path: &Path,
    saw_data: &AtomicBool,
) -> Result<SnapshotOutcome> {
    let mut spool = SpoolWriter::create(spool_path)?;
    let mut parser = NettraceParser::new();
    let mut capture = HeapDumpCapture::new();
    let mut counts = Counts::default();
    let mut completed = None;
    let mut failure: Option<Error> = None;

    loop {
        match session.read_chunk(parser.spare()) {
            Ok(0) => {
                if completed.is_none() {
                    failure = Some(Error::Snapshot(
                        "stream closed before the dump GC completed".into(),
                    ));
                }
                break;
            }
            Ok(n) => {
                let commit = parser.commit(n, |event| {
                    if failure.is_some() {
                        return;
                    }
                    let on_event = capture.on_event(&event, &mut |item| match item {
                        CaptureItem::Dump(dump) => {
                            if let Err(error) = spool_record(&mut spool, dump, &mut counts) {
                                failure = Some(Error::Io(error));
                            }
                        }
                        CaptureItem::Complete(gc) => completed = Some(gc),
                    });
                    if let Err(fault) = on_event {
                        failure = Some(Error::Snapshot(fault.to_string()));
                    }
                });
                if let Err(error) = commit {
                    failure = Some(Error::Parse(error));
                }
                if capture.saw_dump_data() {
                    saw_data.store(true, Ordering::Relaxed);
                }
                if failure.is_some() || completed.is_some() {
                    break;
                }
            }
            Err(error) => {
                failure = Some(Error::Io(error));
                break;
            }
        }
    }

    let gc = completed
        .ok_or_else(|| failure.unwrap_or_else(|| Error::Snapshot("no dump GC completed".into())))?;
    spool.finish()?;
    Ok(SnapshotOutcome {
        spool_path: spool_path.to_path_buf(),
        gc_number: gc.number,
        pause_ns: gc.pause_ns,
        types: counts.types,
        nodes: counts.nodes,
        edges: counts.edges,
        roots: counts.roots,
        unreadable: capture.unreadable(),
    })
}

#[derive(Default)]
struct Counts {
    types: u64,
    nodes: u64,
    edges: u64,
    roots: u64,
}

/// Maps one dump event to its spool record (`wolf-dotnet` owns the protocol,
/// `wolf-briefcase` owns the spool; the mapping is the host's wiring).
fn spool_record(
    spool: &mut SpoolWriter,
    dump: HeapDumpEvent,
    counts: &mut Counts,
) -> std::io::Result<()> {
    let record = match dump {
        HeapDumpEvent::Types(rows) => {
            counts.types += rows.len() as u64;
            SpoolRecord::Types(
                rows.into_iter()
                    .map(|row| SpoolType {
                        type_id: row.type_id,
                        module_id: row.module_id,
                        flags: row.flags,
                        name: row.name,
                    })
                    .collect(),
            )
        }
        HeapDumpEvent::Nodes { index, rows } => {
            counts.nodes += rows.len() as u64;
            SpoolRecord::Nodes {
                index,
                rows: rows
                    .into_iter()
                    .map(|row| SpoolNode {
                        address: row.address,
                        size: row.size,
                        type_id: row.type_id,
                        edge_count: row.edge_count,
                    })
                    .collect(),
            }
        }
        HeapDumpEvent::Edges { index, rows } => {
            counts.edges += rows.len() as u64;
            SpoolRecord::Edges {
                index,
                rows: rows
                    .into_iter()
                    .map(|row| SpoolEdge {
                        target: row.target,
                        referencing_field_id: row.referencing_field_id,
                    })
                    .collect(),
            }
        }
        HeapDumpEvent::RootEdges { index, rows } => {
            counts.roots += rows.len() as u64;
            SpoolRecord::RootEdges {
                index,
                rows: rows
                    .into_iter()
                    .map(|row| SpoolRootEdge {
                        address: row.address,
                        kind: row.kind,
                        flags: row.flags,
                        root_id: row.root_id,
                    })
                    .collect(),
            }
        }
        HeapDumpEvent::DependentHandleEdges { index, rows } => {
            counts.roots += rows.len() as u64;
            SpoolRecord::DependentHandles {
                index,
                rows: rows
                    .into_iter()
                    .map(|row| SpoolDependentHandle {
                        key: row.key,
                        value: row.value,
                        root_id: row.root_id,
                    })
                    .collect(),
            }
        }
        HeapDumpEvent::StaticVars(rows) => {
            counts.roots += rows.len() as u64;
            SpoolRecord::StaticVars(
                rows.into_iter()
                    .map(|row| SpoolStaticVar {
                        root_id: row.root_id,
                        object_id: row.object_id,
                        type_id: row.type_id,
                        flags: row.flags,
                        field_name: row.field_name,
                    })
                    .collect(),
            )
        }
        HeapDumpEvent::Rcws(rows) => SpoolRecord::Rcws(
            rows.into_iter()
                .map(|row| SpoolRcw {
                    object_id: row.object_id,
                    type_id: row.type_id,
                    i_unknown: row.i_unknown,
                    ref_count: row.ref_count,
                    flags: row.flags,
                })
                .collect(),
        ),
        HeapDumpEvent::CcwRoots(rows) => {
            counts.roots += rows.len() as u64;
            SpoolRecord::CcwRoots(
                rows.into_iter()
                    .map(|row| SpoolCcw {
                        root_id: row.root_id,
                        object_id: row.object_id,
                        type_id: row.type_id,
                        i_unknown: row.i_unknown,
                        ref_count: row.ref_count,
                        flags: row.flags,
                    })
                    .collect(),
            )
        }
        HeapDumpEvent::GenerationRange(row) => SpoolRecord::GenerationRange(SpoolGenerationRange {
            generation: row.generation,
            start: row.start,
            used_length: row.used_length,
            reserved_length: row.reserved_length,
        }),
        // Boundary markers live in the session, not in the heap data.
        HeapDumpEvent::GenAwareBegin { .. } | HeapDumpEvent::GenAwareEnd { .. } => {
            return Ok(());
        }
    };
    spool.write(&record)
}

// ---- Command execution with safety limits (P2-4, `collector-dotnet.md` §6.1) ----

use std::collections::{HashMap, HashSet};

use serde_json::json;
use wolf_contract::{ArtifactRef, Command, CommandResult, CommandStatus, Event};
use wolf_dotnet::{
    ARTIFACT_KIND_BRIEFCASE, COMMAND_HEAP_SNAPSHOT, EVENT_SNAPSHOT_FAILED, EVENT_SNAPSHOT_FINISHED,
    EVENT_SNAPSHOT_STARTED,
};
use wolf_process::free_space_bytes;
use wolf_storage::ArtifactRow;

/// Estimated `.briefcase` bytes per heap object (`collector-dotnet.md` §6.1).
const BYTES_PER_OBJECT_ESTIMATE: u64 = 40;

/// The safety limits of §6.1. The collector enforces them itself, regardless of who
/// sent the command — they are the last line of defense for the target process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotLimits {
    /// Minimum time between two snapshots of the same target.
    pub min_interval: Duration,
    /// Snapshots in progress at once, across all targets.
    pub max_concurrent: usize,
    /// Free bytes the artifact volume must have. A floor: when the caller knows the
    /// heap's object count (e.g. from a previous snapshot), the estimate of
    /// 40 bytes/object raises the requirement.
    pub min_free_bytes: u64,
}

impl Default for SnapshotLimits {
    fn default() -> Self {
        Self {
            min_interval: Duration::from_secs(5),
            max_concurrent: 1,
            min_free_bytes: 1 << 30,
        }
    }
}

/// What a successful capture + build produced (the event measurements and the
/// artifact-index row come from here).
#[derive(Debug, Clone)]
pub struct CaptureSummary {
    /// Artifact file name, relative to the artifact directory.
    pub file_name: String,
    /// `.briefcase` file size.
    pub bytes: u64,
    pub heap_bytes: u64,
    pub objects: u64,
    pub edges: u64,
    pub roots: u64,
    /// Objects whose type no `BulkType` event named. A large share here means another
    /// tracing session held the runtime's Type keyword during the capture (the runtime
    /// names each type once per process while that keyword is on), or the runtime shed
    /// type events (`collector-dotnet.md` §6.2).
    pub unknown_types: u64,
    pub gc_number: u32,
    pub pause_ns: i64,
}

/// The outcome of executing a `heap_snapshot` command: the contract's result, the
/// lifecycle events (`dotnet.snapshot.started` / `.finished` / `.failed`), and the
/// artifact-index row on success. Storage routing is the caller's job.
#[derive(Debug)]
pub struct SnapshotReport {
    pub result: CommandResult,
    pub events: Vec<Event>,
    pub artifact: Option<ArtifactRow>,
}

/// Executes `heap_snapshot` commands under the §6.1 limits. State is in-memory: the
/// limits police *this* host's captures (a restarted host protects itself via the disk
/// check and the pause cost being visible in telemetry).
#[derive(Debug, Default)]
pub struct SnapshotManager {
    limits: SnapshotLimits,
    in_progress: HashSet<u32>,
    last_finished: HashMap<u32, Instant>,
}

impl SnapshotManager {
    pub fn new(limits: SnapshotLimits) -> Self {
        Self {
            limits,
            ..Self::default()
        }
    }

    /// Admission check (`§6.1`): every rejection names its reason. On success the target
    /// is marked in progress; [`SnapshotManager::finish`] releases it.
    pub fn admit(
        &mut self,
        pid: u32,
        estimated_objects: Option<u64>,
        out_dir: &Path,
    ) -> std::result::Result<(), String> {
        if self.in_progress.contains(&pid) {
            return Err("a snapshot of this target is already in progress".into());
        }
        if self.in_progress.len() >= self.limits.max_concurrent {
            return Err(format!(
                "global snapshot concurrency limit ({}) reached",
                self.limits.max_concurrent
            ));
        }
        if let Some(last) = self.last_finished.get(&pid) {
            let elapsed = last.elapsed();
            if elapsed < self.limits.min_interval {
                let left = (self.limits.min_interval - elapsed).as_secs();
                return Err(format!("min_interval_s not elapsed ({left} s left)"));
            }
        }
        let required = self.limits.min_free_bytes.max(
            estimated_objects
                .unwrap_or(0)
                .saturating_mul(BYTES_PER_OBJECT_ESTIMATE),
        );
        let free = free_space_bytes(out_dir).map_err(|error| {
            format!(
                "cannot check free disk space on {}: {error}",
                out_dir.display()
            )
        })?;
        if free < required {
            return Err(format!(
                "insufficient disk space on {}: need {:.1} GiB, have {:.1} GiB",
                out_dir.display(),
                required as f64 / (1u64 << 30) as f64,
                free as f64 / (1u64 << 30) as f64,
            ));
        }
        self.in_progress.insert(pid);
        Ok(())
    }

    /// Releases the in-progress mark and stamps the interval start. Failed captures
    /// stamp too: the target may already have paid the dump GC's pause, and a retry
    /// storm is exactly what `min_interval` exists to prevent.
    pub fn finish(&mut self, pid: u32) {
        self.in_progress.remove(&pid);
        self.last_finished.insert(pid, Instant::now());
    }

    /// Executes one command: admission, capture + build, result + events + index row.
    pub fn execute(
        &mut self,
        command: &Command,
        pid: u32,
        out_dir: &Path,
        handle: &tokio::runtime::Handle,
    ) -> SnapshotReport {
        self.execute_with(command, pid, out_dir, None, || {
            capture_and_build(command, pid, out_dir, handle)
        })
    }

    /// `execute` with the capture step injected, so tests exercise the limit and
    /// reporting logic without a live .NET process. `estimated_objects` feeds the disk
    /// check (§6.1: 40 bytes/object); the CLI passes `None`.
    pub fn execute_with(
        &mut self,
        command: &Command,
        pid: u32,
        out_dir: &Path,
        estimated_objects: Option<u64>,
        run: impl FnOnce() -> std::result::Result<CaptureSummary, String>,
    ) -> SnapshotReport {
        let event = |kind: &str, data: serde_json::Value| Event {
            ts: Timestamp::now(),
            target: command.target.clone(),
            kind: kind.to_owned(),
            data: data.as_object().expect("event object").clone(),
        };
        let command_id = command.command_id.0.clone();

        let rejected = |reason: String| SnapshotReport {
            result: CommandResult {
                command_id: command.command_id.clone(),
                status: CommandStatus::Rejected,
                artifact: None,
                message: Some(reason.clone()),
            },
            events: vec![event(
                EVENT_SNAPSHOT_FAILED,
                json!({ "command_id": command_id, "error": reason, "rejected": true }),
            )],
            artifact: None,
        };

        if command.name != COMMAND_HEAP_SNAPSHOT {
            return rejected(format!("unknown command {:?}", command.name));
        }
        if let Err(reason) = self.admit(pid, estimated_objects, out_dir) {
            return rejected(reason);
        }

        let mut events = vec![event(
            EVENT_SNAPSHOT_STARTED,
            json!({ "command_id": command_id }),
        )];
        let outcome = run();
        self.finish(pid);

        match outcome {
            Ok(summary) => {
                let pause_ms = summary.pause_ns as f64 / 1e6;
                events.push(event(
                    EVENT_SNAPSHOT_FINISHED,
                    json!({
                        "command_id": command_id,
                        "artifact": summary.file_name,
                        "objects": summary.objects,
                        "size_mb": summary.heap_bytes as f64 / 1e6,
                        "pause_ms": pause_ms,
                        "unknown_types": summary.unknown_types,
                    }),
                ));
                SnapshotReport {
                    result: CommandResult {
                        command_id: command.command_id.clone(),
                        status: CommandStatus::Done,
                        artifact: Some(ArtifactRef {
                            kind: ARTIFACT_KIND_BRIEFCASE.to_owned(),
                            path: summary.file_name.clone(),
                        }),
                        message: None,
                    },
                    events,
                    artifact: Some(ArtifactRow {
                        path: summary.file_name,
                        kind: ARTIFACT_KIND_BRIEFCASE.to_owned(),
                        target: command.target.clone(),
                        ts: Timestamp::now(),
                        command_id: Some(command.command_id.0.clone()),
                        reason: command.reason.clone(),
                        size_bytes: summary.bytes,
                        objects: summary.objects,
                        pause_ms,
                    }),
                }
            }
            Err(message) => {
                events.push(event(
                    EVENT_SNAPSHOT_FAILED,
                    json!({ "command_id": command_id, "error": message }),
                ));
                SnapshotReport {
                    result: CommandResult {
                        command_id: command.command_id.clone(),
                        status: CommandStatus::Failed,
                        artifact: None,
                        message: Some(message),
                    },
                    events,
                    artifact: None,
                }
            }
        }
    }
}

/// Human-readable warning when a snapshot lost a significant share of its type names
/// (`collector-dotnet.md` §6.2): the runtime names each type only once per process while
/// the `Type` keyword is on, so a concurrent tracing session holding that keyword
/// (dotnet-trace, Visual Studio diagnostics, ...) leaves the heap walk's types unnamed
/// and the briefcase full of `!unknown` placeholders. `None` below 1% of objects.
pub fn unknown_types_warning(report: &SnapshotReport) -> Option<String> {
    let finished = report
        .events
        .iter()
        .find(|event| event.kind == EVENT_SNAPSHOT_FINISHED)?;
    let unknown = finished.data["unknown_types"].as_u64().unwrap_or(0);
    let objects = finished.data["objects"].as_u64().unwrap_or(0);
    if objects == 0 || unknown <= objects / 100 {
        return None;
    }
    Some(format!(
        "{unknown} of {objects} objects have unknown types ({:.0}%); another tracing \
         session with the runtime's Type keyword was likely active during the capture — \
         close it (dotnet-trace, VS diagnostics, ...) and recapture",
        unknown as f64 / objects as f64 * 100.0,
    ))
}

/// Capture + build for one command (the production `run` of [`SnapshotManager::execute`]):
/// spool the heap dump, build the `.briefcase`, delete the spool. Errors arrive as text:
/// they land in the `dotnet.snapshot.failed` event and the result message.
fn capture_and_build(
    command: &Command,
    pid: u32,
    out_dir: &Path,
    handle: &tokio::runtime::Handle,
) -> std::result::Result<CaptureSummary, String> {
    let host = host_name();
    let captured_ns = Timestamp::now().as_nanos();
    let outcome = capture_heap_dump(pid, out_dir, handle).map_err(|error| error.to_string())?;

    let file_name = briefcase_file_name(&host, pid, captured_ns);
    let info = BuildInfo {
        target_id: command.target.to_string(),
        pid,
        host,
        captured_ns,
        gc_number: outcome.gc_number,
        pause_ns: outcome.pause_ns,
        runtime_version: None, // not collected yet
        reason: command.reason.clone(),
        command_id: Some(command.command_id.0.clone()),
        collector_version: env!("CARGO_PKG_VERSION").to_owned(),
    };
    let stats = build_briefcase(&outcome.spool_path, &out_dir.join(&file_name), &info)
        .map_err(|error| error.to_string());
    // The spool was the build's raw material; the briefcase replaces it (or nothing
    // survives a failed build, §8).
    let _ = std::fs::remove_file(&outcome.spool_path);
    let stats = stats?;

    Ok(CaptureSummary {
        file_name,
        bytes: stats.bytes,
        heap_bytes: stats.heap_bytes,
        objects: stats.objects,
        edges: stats.edges,
        roots: stats.roots,
        unknown_types: stats.unknown_type_objects,
        gc_number: outcome.gc_number,
        pause_ns: outcome.pause_ns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use wolf_contract::CommandId;

    fn command(name: &str) -> Command {
        Command {
            command_id: CommandId("c-1".into()),
            target: "pid:42.1@testhost".parse().expect("target"),
            name: name.to_owned(),
            reason: "test".into(),
            params: Default::default(),
        }
    }

    fn summary() -> CaptureSummary {
        CaptureSummary {
            file_name: "testhost_42_2026-01-01T00-00-00.briefcase".into(),
            bytes: 1_000_000,
            heap_bytes: 100_000_000,
            objects: 10_000,
            edges: 9_000,
            roots: 100,
            unknown_types: 0,
            gc_number: 5,
            pause_ns: 20_000_000,
        }
    }

    fn manager(limits: SnapshotLimits) -> SnapshotManager {
        SnapshotManager::new(limits)
    }

    fn limits() -> SnapshotLimits {
        SnapshotLimits {
            // The disk check must not depend on the test machine's free space.
            min_free_bytes: 0,
            ..SnapshotLimits::default()
        }
    }

    #[test]
    fn rejects_a_second_snapshot_of_the_same_target() {
        let mut manager = manager(limits());
        let dir = std::env::temp_dir();
        manager.admit(42, None, &dir).expect("first admits");
        let reason = manager.admit(42, None, &dir).expect_err("second rejects");
        assert!(reason.contains("already in progress"), "{reason}");
    }

    #[test]
    fn rejects_beyond_global_concurrency() {
        let mut manager = manager(SnapshotLimits {
            max_concurrent: 1,
            ..limits()
        });
        let dir = std::env::temp_dir();
        manager.admit(42, None, &dir).expect("first admits");
        let reason = manager
            .admit(43, None, &dir)
            .expect_err("other target rejects");
        assert!(reason.contains("concurrency"), "{reason}");
    }

    #[test]
    fn rejects_within_min_interval_and_allows_after() {
        let mut manager = manager(limits());
        let dir = std::env::temp_dir();
        manager.admit(42, None, &dir).expect("first admits");
        manager.finish(42);
        let reason = manager.admit(42, None, &dir).expect_err("too soon rejects");
        assert!(reason.contains("min_interval_s"), "{reason}");

        let mut no_interval = SnapshotManager::new(SnapshotLimits {
            min_interval: Duration::ZERO,
            ..limits()
        });
        no_interval.admit(42, None, &dir).expect("first admits");
        no_interval.finish(42);
        no_interval
            .admit(42, None, &dir)
            .expect("interval zero allows");
    }

    #[test]
    fn rejects_on_insufficient_disk_space() {
        let mut manager = manager(SnapshotLimits {
            min_free_bytes: u64::MAX,
            ..limits()
        });
        let reason = manager
            .admit(42, None, &std::env::temp_dir())
            .expect_err("no disk is that big");
        assert!(reason.contains("insufficient disk space"), "{reason}");

        // The 40-bytes/object estimate raises the floor when the count is known (§6.1).
        let mut manager = SnapshotManager::new(limits());
        manager
            .admit(42, Some(1_000_000), &std::env::temp_dir())
            .expect("40 MB estimate fits any test disk");
    }

    #[test]
    fn rejected_commands_return_reasons_and_emit_an_event() {
        let mut manager = manager(limits());
        let mut unknown = command("defragment_heap");
        let report = manager.execute_with(&unknown, 42, &std::env::temp_dir(), None, || {
            panic!("rejected commands never reach the capture")
        });
        assert_eq!(report.result.status, CommandStatus::Rejected);
        assert_eq!(
            report.result.message.as_deref(),
            Some("unknown command \"defragment_heap\"")
        );
        assert_eq!(report.events.len(), 1);
        assert_eq!(report.events[0].kind, EVENT_SNAPSHOT_FAILED);
        assert_eq!(report.events[0].data["rejected"], true);
        assert_eq!(report.events[0].data["command_id"], "c-1");

        unknown.name = COMMAND_HEAP_SNAPSHOT.into();
        manager
            .admit(42, None, &std::env::temp_dir())
            .expect("admit");
        let report = manager.execute_with(&unknown, 42, &std::env::temp_dir(), None, || {
            panic!("rejected commands never reach the capture")
        });
        assert_eq!(report.result.status, CommandStatus::Rejected);
        assert!(
            report
                .result
                .message
                .expect("message")
                .contains("already in progress")
        );
    }

    #[test]
    fn a_successful_command_reports_events_and_the_artifact_row() {
        let mut manager = manager(limits());
        let command = command(COMMAND_HEAP_SNAPSHOT);
        let report =
            manager.execute_with(&command, 42, &std::env::temp_dir(), None, || Ok(summary()));

        assert_eq!(report.result.status, CommandStatus::Done);
        let artifact = report.result.artifact.expect("artifact ref");
        assert_eq!(artifact.kind, ARTIFACT_KIND_BRIEFCASE);
        assert_eq!(artifact.path, "testhost_42_2026-01-01T00-00-00.briefcase");

        assert_eq!(report.events.len(), 2);
        assert_eq!(report.events[0].kind, EVENT_SNAPSHOT_STARTED);
        assert_eq!(report.events[1].kind, EVENT_SNAPSHOT_FINISHED);
        assert_eq!(report.events[1].data["objects"], 10_000);
        assert_eq!(report.events[1].data["pause_ms"], 20.0);
        assert_eq!(report.events[1].data["size_mb"], 100.0);
        assert_eq!(report.events[1].data["unknown_types"], 0);

        let row = report.artifact.expect("artifact row");
        assert_eq!(row.path, artifact.path);
        assert_eq!(row.command_id.as_deref(), Some("c-1"));
        assert_eq!(row.reason, "test");
        assert_eq!(row.objects, 10_000);
        assert_eq!(row.size_bytes, 1_000_000);

        // The finished capture stamps the interval: an immediate retry is rejected.
        let report = manager.execute_with(&command, 42, &std::env::temp_dir(), None, || {
            panic!("rejected commands never reach the capture")
        });
        assert_eq!(report.result.status, CommandStatus::Rejected);
    }

    #[test]
    fn a_failed_capture_reports_failure_and_stamps_the_interval() {
        let mut manager = manager(limits());
        let command = command(COMMAND_HEAP_SNAPSHOT);
        let report = manager.execute_with(&command, 42, &std::env::temp_dir(), None, || {
            Err("block gap in the dump stream".to_owned())
        });
        assert_eq!(report.result.status, CommandStatus::Failed);
        assert_eq!(
            report.result.message.as_deref(),
            Some("block gap in the dump stream")
        );
        assert!(report.artifact.is_none());
        assert_eq!(report.events.len(), 2);
        assert_eq!(report.events[1].kind, EVENT_SNAPSHOT_FAILED);
        assert_eq!(
            report.events[1].data["error"],
            "block gap in the dump stream"
        );
        assert!(report.events[1].data.get("rejected").is_none());

        // A retry right after a failure is rejected: the target may have paid the pause.
        let report = manager.execute_with(&command, 42, &std::env::temp_dir(), None, || {
            panic!("rejected commands never reach the capture")
        });
        assert_eq!(report.result.status, CommandStatus::Rejected);
    }
}
