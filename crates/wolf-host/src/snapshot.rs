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

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use wolf_briefcase::{
    SpoolCcw, SpoolDependentHandle, SpoolEdge, SpoolGenerationRange, SpoolNode, SpoolRcw,
    SpoolRecord, SpoolRootEdge, SpoolStaticVar, SpoolType, SpoolWriter,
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
