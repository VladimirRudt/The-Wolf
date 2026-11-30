//! The session thread (D13): one thread per attached target, owning everything about its
//! target's diagnostic session — blocking reads straight into the nettrace parser's
//! buffer, GC correlation and counter decoding in place, mapping to contract points and
//! events, and the target/session lifecycle events. Results go straight to the writer's
//! bounded queue; a full queue blocks here — that is the backpressure (D13): the pipe
//! fills, the runtime drops, and the parser counts the sequence gaps.
//!
//! [`SessionDecoder`] holds all decoding state and is I/O-free, so tests can drive it
//! with recorded streams; [`SessionTarget`] holds the mapping state (series descriptors,
//! lifecycle flags) and is I/O-free for the same reason; [`run_session`] is the thin
//! I/O loop around them.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;

use serde_json::{Map, Value, json};
use wolf_contract::{TargetId, Timestamp};
use wolf_dotnet::{
    ContractMapper as _, Decoded, DotnetTelemetry, EcEvent, EcSeries, EcStringPool, GcCorrelator,
    GcSeries, Gen0Summary, add_gen0, decode_counter,
};
use wolf_ipc::{EventSession, ProcessInfo, SessionId};
use wolf_nettrace::{NettraceParser, ParseError};

use super::SessionStats;
use crate::stats::HostStats;
use crate::writer::StoreOp;

const TARGET_ATTACHED: &str = "target.attached";
const TARGET_DETACHED: &str = "target.detached";
const SESSION_STARTED: &str = "session.started";
const SESSION_LOST: &str = "session.lost";

/// What a session thread decodes; [`SessionTarget`] maps it to contract points and events.
#[derive(Debug)]
pub enum SessionItem {
    /// A correlated GC (gen1/gen2) or a per-second gen0 summary.
    Telemetry(DotnetTelemetry),
    /// One `System.Runtime` counter sample; `ts` is the event time converted to UTC.
    Counter { ts: Timestamp, counter: EcEvent },
    /// The stream ended; carries why. Always the last item of a session.
    Ended(SessionEnd),
}

/// Why a session's stream ended (`target.detached` / `session.lost` reasons, §2).
#[derive(Debug)]
pub enum SessionEnd {
    /// End of stream: the process exited or the session was stopped.
    StreamClosed,
    /// Corrupt stream; no resync is possible (`docs/collector-dotnet.md` §3.1).
    ParseError(ParseError),
    Io(io::Error),
}

impl std::fmt::Display for SessionEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StreamClosed => write!(f, "stream closed"),
            Self::ParseError(e) => write!(f, "corrupt stream: {e}"),
            Self::Io(e) => write!(f, "stream error: {e}"),
        }
    }
}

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

/// Everything a session thread needs to map its own stream: the target's series and its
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

    /// Maps one decoded item to store ops. `Ended` is terminal: it sets the lifecycle
    /// flags and emits the detach events.
    pub fn map(&mut self, item: SessionItem, stats: &HostStats, emit: &mut dyn FnMut(StoreOp)) {
        match item {
            SessionItem::Telemetry(telemetry) => {
                telemetry.to_events(&self.id, &mut |event| emit(StoreOp::Event(event)));
                telemetry.to_points(self.gc.ids(), &mut |point| {
                    emit(StoreOp::Point(point));
                });
            }
            SessionItem::Counter { ts, counter } => match self.ec.point(ts, &counter) {
                Some(point) => emit(StoreOp::Point(point)),
                None => {
                    stats.counters_skipped.fetch_add(1, Ordering::Relaxed);
                }
            },
            SessionItem::Ended(end) => {
                self.flags.detached.store(true, Ordering::Relaxed);
                self.flags.active.store(false, Ordering::Relaxed);
                match end {
                    SessionEnd::StreamClosed => {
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
                            event_data([
                                ("kind", json!("telemetry")),
                                ("reason", json!(reason)),
                            ]),
                        ));
                        emit(self.event(TARGET_DETACHED, event_data([("reason", json!("error"))])));
                    }
                }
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

/// All state of one session's decode path: parser, GC correlation, gen0 summary and the
/// counter string pool. No I/O: feed bytes via [`Self::spare`] + [`Self::commit`].
#[derive(Debug)]
pub struct SessionDecoder {
    parser: NettraceParser,
    correlator: GcCorrelator,
    gen0_pending: Option<Gen0Summary>,
    pool: EcStringPool,
    stats: Arc<SessionStats>,
}

impl SessionDecoder {
    pub fn new(stats: Arc<SessionStats>) -> Self {
        Self {
            parser: NettraceParser::new(),
            correlator: GcCorrelator::new(),
            gen0_pending: None,
            pool: EcStringPool::new(),
            stats,
        }
    }

    /// Where the next chunk goes (`read_chunk(parser.spare())`).
    pub fn spare(&mut self) -> &mut [u8] {
        self.parser.spare()
    }

    /// Decodes `n` freshly read bytes; every produced item goes to `emit`.
    ///
    /// # Errors
    ///
    /// A corrupt stream. The session cannot be resynced; end it.
    pub fn commit(
        &mut self,
        n: usize,
        emit: &mut impl FnMut(SessionItem),
    ) -> Result<(), ParseError> {
        let Self {
            parser,
            correlator,
            gen0_pending,
            pool,
            stats,
        } = self;
        parser.commit(n, |event| {
            correlator.on_event(&event, &mut |gc| {
                if gc.generation == 0 {
                    // gen0 runs far too often to store one event per GC (§3.2).
                    add_gen0(gen0_pending, gc, &mut |summary| {
                        emit(SessionItem::Telemetry(DotnetTelemetry::Gen0Summary(
                            summary,
                        )));
                    });
                } else {
                    emit(SessionItem::Telemetry(DotnetTelemetry::Gc(gc)));
                }
            });
            match decode_counter(&event, pool) {
                Decoded::Other => {}
                Decoded::Unreadable => {
                    stats.unreadable_counters.fetch_add(1, Ordering::Relaxed);
                }
                Decoded::Value(counter) => {
                    emit(SessionItem::Counter {
                        ts: Timestamp::from_nanos(event.time_utc_ns()),
                        counter,
                    });
                }
            }
        })?;
        self.sync_stats();
        Ok(())
    }

    /// Session end: the pending gen0 summary is emitted at session stop (§3.2), then the
    /// final stats snapshot.
    pub fn finish(&mut self, emit: &mut impl FnMut(SessionItem)) {
        if let Some(summary) = self.gen0_pending.take() {
            emit(SessionItem::Telemetry(DotnetTelemetry::Gen0Summary(
                summary,
            )));
        }
        self.sync_stats();
    }

    fn sync_stats(&self) {
        let parser = self.parser.stats();
        SessionStats::set(&self.stats.events, parser.events);
        SessionStats::set(&self.stats.dropped, parser.dropped_events);
        SessionStats::set(&self.stats.unknown, parser.unknown_events);
        SessionStats::set(&self.stats.skipped_blocks, parser.skipped_blocks);
        let correlator = self.correlator.stats();
        SessionStats::set(&self.stats.gcs, correlator.gcs);
        SessionStats::set(&self.stats.unreadable_gc, correlator.unreadable_events);
        SessionStats::set(&self.stats.stale, correlator.stale_entries);
    }
}

/// The session thread's whole job: register, announce, read, decode, map, forward. If
/// the writer is gone (the host is unwinding), sends fail and the thread winds down.
#[allow(clippy::too_many_arguments)]
pub fn run_session(
    mut session: EventSession,
    session_id: SessionId,
    mut target: SessionTarget,
    info: ProcessInfo,
    tx: SyncSender<StoreOp>,
    stats: Arc<SessionStats>,
    host_stats: Arc<HostStats>,
) {
    let mut decoder = SessionDecoder::new(stats);
    let _ = tx.send(target.register_op());
    let _ = tx.send(target.attached_event(&info));
    let _ = tx.send(target.started_event(session_id));
    let mut alive = true;
    let mut forward = |item| {
        target.map(item, &host_stats, &mut |op| {
            if tx.send(op).is_err() {
                // The writer is gone; keep decoding nothing, just unwind.
                alive = false;
            }
        });
    };
    let end = loop {
        if !alive {
            // Report a clean end; the record itself will fail to send, which is fine.
            break SessionEnd::StreamClosed;
        }
        match session.read_chunk(decoder.spare()) {
            Ok(0) => break SessionEnd::StreamClosed,
            Ok(n) => {
                decoder.stats.bytes.fetch_add(n as u64, Ordering::Relaxed);
                if let Err(error) = decoder.commit(n, &mut forward) {
                    break SessionEnd::ParseError(error);
                }
            }
            Err(error) => break SessionEnd::Io(error),
        }
    };
    decoder.finish(&mut forward);
    forward(SessionItem::Ended(end));
}
