//! The session thread (D13): one thread per attached target, owning everything about its
//! target's diagnostic session — GC correlation and counter decoding in place, mapping to
//! contract points and events, and the target/session lifecycle events. Results go
//! straight to the writer's bounded queue; a full queue blocks here — that is the
//! backpressure (D13): the pipe fills, the runtime drops, and the parser counts the
//! sequence gaps.
//!
//! [`SessionDecoder`] holds all decoding and mapping state and is I/O-free, so tests can
//! drive it with recorded streams; [`run_session`] is the thin I/O loop around it (the
//! shared [`read_stream`](crate::read_stream) pump).

use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;

use serde_json::{Map, Value, json};
use wolf_contract::{TargetId, Timestamp};
use wolf_dotnet::{
    ContractMapper as _, Decoded, DotnetTelemetry, EcEvent, EcSeries, GcCorrelator, GcSeries,
    Gen0Summary, add_gen0, decode_counter,
};
use wolf_ipc::{EventSession, ProcessInfo, SessionId};
use wolf_nettrace::{Event, NettraceParser, Stats};

use super::SessionStats;
use crate::stats::HostStats;
use crate::stream::{Flow, Pump, StreamEnd, read_stream};
use crate::writer::StoreOp;

const TARGET_ATTACHED: &str = "target.attached";
const TARGET_DETACHED: &str = "target.detached";
const SESSION_STARTED: &str = "session.started";
const SESSION_LOST: &str = "session.lost";

/// Lifecycle flags shared between the host, the session thread and the process sampler.
/// Created by the host, carried into the session thread, so stop and liveness signals
/// work without reaching into a running thread.
#[derive(Debug, Clone)]
pub struct TargetFlags {
    /// Process liveness: false stops the sampler's polling of this target.
    pub active: Arc<AtomicBool>,
    /// Set by the host when it asks the runtime to stop the session: a clean end is
    /// expected ("stopped", not "exited").
    pub detaching: Arc<AtomicBool>,
    /// Set by the session thread when the session stream ends.
    pub detached: Arc<AtomicBool>,
}

impl TargetFlags {
    pub fn new() -> Self {
        Self {
            active: Arc::new(AtomicBool::new(true)),
            detaching: Arc::new(AtomicBool::new(false)),
            detached: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl Default for TargetFlags {
    fn default() -> Self {
        Self::new()
    }
}

/// Everything a session needs to map its own stream: the target's series and its
/// lifecycle flags. One thread per session means the session owns its routing state
/// outright — no slots, no shared target table.
#[derive(Debug)]
pub struct SessionTarget {
    id: TargetId,
    first_seen: Timestamp,
    gc: GcSeries,
    ec: EcSeries,
    flags: TargetFlags,
}

impl SessionTarget {
    pub fn new(
        id: TargetId,
        first_seen: Timestamp,
        gc: GcSeries,
        ec: EcSeries,
        flags: TargetFlags,
    ) -> Self {
        Self {
            id,
            first_seen,
            gc,
            ec,
            flags,
        }
    }

    pub fn id(&self) -> &TargetId {
        &self.id
    }

    /// The registration op: the target and every series this session can emit.
    /// Idempotent in storage, so the sampler's registration may arrive in any order.
    pub fn register_op(&self) -> StoreOp {
        let mut descriptors =
            Vec::with_capacity(self.gc.descriptors().len() + self.ec.descriptors().len());
        descriptors.extend_from_slice(self.gc.descriptors());
        descriptors.extend_from_slice(self.ec.descriptors());
        StoreOp::Register {
            target: self.id.clone(),
            first_seen: self.first_seen,
            descriptors: descriptors.into_boxed_slice(),
        }
    }

    /// `target.attached` with the process metadata.
    pub fn attached_event(&self, info: &ProcessInfo) -> StoreOp {
        let mut data = event_data([
            ("command_line", json!(info.command_line)),
            ("os", json!(info.os)),
            ("arch", json!(info.arch)),
        ]);
        if let Some(version) = &info.clr_product_version {
            data.insert("clr_version".into(), json!(version));
        }
        if let Some(entrypoint) = &info.entrypoint_assembly {
            data.insert("entrypoint".into(), json!(entrypoint));
        }
        self.event(TARGET_ATTACHED, data)
    }

    /// `session.started`.
    pub fn started_event(&self, session_id: SessionId) -> StoreOp {
        self.event(
            SESSION_STARTED,
            event_data([
                ("kind", json!("telemetry")),
                ("session_id", json!(session_id.to_string())),
            ]),
        )
    }

    /// `target.detached` with a reason, for a session that never started (the runtime
    /// rejected the session request): there is no stream to report the end over.
    pub fn attach_failed_event(&self, reason: &str) -> StoreOp {
        self.flags.detached.store(true, Ordering::Relaxed);
        self.flags.active.store(false, Ordering::Relaxed);
        self.event(TARGET_DETACHED, event_data([("reason", json!(reason))]))
    }

    /// Maps one correlated GC or gen0 summary to store ops.
    pub fn emit_telemetry(&self, telemetry: DotnetTelemetry, emit: &mut dyn FnMut(StoreOp)) {
        telemetry.to_events(&self.id, &mut |event| emit(StoreOp::Event(event)));
        telemetry.to_points(self.gc.ids(), &mut |point| {
            emit(StoreOp::Point(point));
        });
    }

    /// Maps one `System.Runtime` counter sample to at most one point; counters the
    /// catalogue doesn't track are skipped and counted in self-telemetry.
    fn emit_counter(
        &self,
        ts: Timestamp,
        counter: &EcEvent,
        stats: &HostStats,
        emit: &mut dyn FnMut(StoreOp),
    ) {
        match self.ec.point(ts, counter) {
            Some(point) => emit(StoreOp::Point(point)),
            None => {
                stats.counters_skipped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// The stream's end is terminal: it sets the lifecycle flags and emits the detach
    /// events.
    pub fn emit_end(&self, end: &StreamEnd, emit: &mut dyn FnMut(StoreOp)) {
        self.flags.detached.store(true, Ordering::Relaxed);
        self.flags.active.store(false, Ordering::Relaxed);
        match end {
            StreamEnd::Stopped | StreamEnd::StreamClosed => {
                let reason = if self.flags.detaching.load(Ordering::Relaxed) {
                    "stopped"
                } else {
                    "exited"
                };
                emit(self.event(TARGET_DETACHED, event_data([("reason", json!(reason))])));
            }
            error => {
                let reason = error.to_string();
                emit(self.event(
                    SESSION_LOST,
                    event_data([("kind", json!("telemetry")), ("reason", json!(reason))]),
                ));
                emit(self.event(TARGET_DETACHED, event_data([("reason", json!("error"))])));
            }
        }
    }

    fn event(&self, kind: &str, data: Map<String, Value>) -> StoreOp {
        StoreOp::Event(wolf_contract::Event {
            ts: Timestamp::now(),
            target: self.id.clone(),
            kind: kind.to_owned(),
            data,
        })
    }
}

fn event_data(pairs: impl IntoIterator<Item = (&'static str, Value)>) -> Map<String, Value> {
    Map::from_iter(
        pairs
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value)),
    )
}

/// All state of one session's decode and mapping path: GC correlation, gen0 summary and
/// the target's series. No I/O: the read loop feeds parsed events via
/// [`Self::on_event`] and reports chunks via [`Self::on_chunk`].
#[derive(Debug)]
pub struct SessionDecoder {
    correlator: GcCorrelator,
    gen0_pending: Option<Gen0Summary>,
    target: SessionTarget,
    stats: Arc<SessionStats>,
}

impl SessionDecoder {
    pub fn new(target: SessionTarget, stats: Arc<SessionStats>) -> Self {
        Self {
            correlator: GcCorrelator::new(),
            gen0_pending: None,
            target,
            stats,
        }
    }

    /// The mapping state (lifecycle ops at session start).
    pub fn target(&self) -> &SessionTarget {
        &self.target
    }

    /// Decodes one parsed event; every produced store op goes to `emit`.
    pub fn on_event(
        &mut self,
        event: &Event<'_>,
        host_stats: &HostStats,
        emit: &mut dyn FnMut(StoreOp),
    ) {
        let Self {
            correlator,
            gen0_pending,
            target,
            ..
        } = self;
        correlator.on_event(event, &mut |gc| {
            if gc.generation == 0 {
                // gen0 runs far too often to store one event per GC (§3.2).
                add_gen0(gen0_pending, gc, &mut |summary| {
                    target.emit_telemetry(DotnetTelemetry::Gen0Summary(summary), emit);
                });
            } else {
                target.emit_telemetry(DotnetTelemetry::Gc(gc), emit);
            }
        });
        match decode_counter(event) {
            Decoded::Other => {}
            Decoded::Unreadable => {
                self.stats
                    .unreadable_counters
                    .fetch_add(1, Ordering::Relaxed);
            }
            Decoded::Value(counter) => {
                let ts = Timestamp::from_nanos(event.time_utc_ns());
                target.emit_counter(ts, &counter, host_stats, emit);
            }
        }
    }

    /// One committed chunk: byte count and the parser's cumulative counters, copied into
    /// the session's self-telemetry.
    pub fn on_chunk(&self, n: usize, parser_stats: Stats) {
        self.stats.bytes.fetch_add(n as u64, Ordering::Relaxed);
        SessionStats::set(&self.stats.events, parser_stats.events);
        SessionStats::set(&self.stats.dropped, parser_stats.dropped_events);
        SessionStats::set(&self.stats.unknown, parser_stats.unknown_events);
        SessionStats::set(&self.stats.skipped_blocks, parser_stats.skipped_blocks);
        let correlator = self.correlator.stats();
        SessionStats::set(&self.stats.gcs, correlator.gcs);
        SessionStats::set(&self.stats.unreadable_gc, correlator.unreadable_events);
        SessionStats::set(&self.stats.stale, correlator.stale_entries);
    }

    /// Session end: the pending gen0 summary is emitted at session stop (§3.2), then the
    /// detach events.
    pub fn finish(&mut self, end: &StreamEnd, emit: &mut dyn FnMut(StoreOp)) {
        if let Some(summary) = self.gen0_pending.take() {
            self.target
                .emit_telemetry(DotnetTelemetry::Gen0Summary(summary), emit);
        }
        self.target.emit_end(end, emit);
    }
}

/// The session thread's whole job: register, announce, read, decode, map, forward. If
/// the writer is gone (the host is unwinding), sends fail and the thread winds down.
#[allow(clippy::too_many_arguments)]
pub fn run_session(
    mut session: EventSession,
    session_id: SessionId,
    target: SessionTarget,
    info: ProcessInfo,
    tx: SyncSender<StoreOp>,
    stats: Arc<SessionStats>,
    host_stats: Arc<HostStats>,
) {
    let mut decoder = SessionDecoder::new(target, stats);
    let _ = tx.send(decoder.target().register_op());
    let _ = tx.send(decoder.target().attached_event(&info));
    let _ = tx.send(decoder.target().started_event(session_id));
    let mut parser = NettraceParser::new();
    let alive = Cell::new(true);
    let mut forward = |op: StoreOp| {
        if tx.send(op).is_err() {
            // The writer is gone; keep decoding nothing, just unwind.
            alive.set(false);
        }
    };
    let mut end = read_stream(&mut session, &mut parser, &mut |pump| {
        match pump {
            Pump::Event(event) => {
                if alive.get() {
                    decoder.on_event(&event, &host_stats, &mut forward);
                }
            }
            Pump::Chunk(n, stats) => decoder.on_chunk(n, stats),
        }
        if alive.get() {
            Flow::Continue
        } else {
            Flow::Stop
        }
    });
    if !alive.get() {
        // Report a clean end; the record itself will fail to send, which is fine.
        end = StreamEnd::StreamClosed;
    }
    decoder.finish(&end, &mut forward);
}
