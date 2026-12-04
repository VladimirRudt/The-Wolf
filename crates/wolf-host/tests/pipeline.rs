//! The session-thread mapping and the writer over an in-memory store: registration,
//! telemetry mapping, batching, lifecycle events, and self-telemetry. (Writer flush-loop
//! semantics are covered by the host end to end; sampler tests are in `sampler.rs`.)

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use wolf_contract::{TargetId, Timestamp};
use wolf_dotnet::{DotnetTelemetry, EcSeries, GcKind, GcReason, GcSeries, HeapStats};
use wolf_host::{
    HostStats, SelfTelemetry, SessionEnd, SessionItem, SessionStatsSnapshot, SessionTarget,
    StoreOp, TargetFlags, Writer, WriterConfig,
};
use wolf_ipc::{ProcessInfo, SessionId};
use wolf_storage::{ReadStore, Store};

const BASE_NS: i64 = 1_760_843_645_000_000_000;

fn ts(nanos: i64) -> Timestamp {
    Timestamp::from_nanos(nanos)
}

fn target() -> TargetId {
    TargetId::new(4812, 1_760_843_645, "srv-a").expect("target")
}

fn gc_completed(generation: u32) -> wolf_dotnet::GcCompleted {
    wolf_dotnet::GcCompleted {
        number: 7,
        generation,
        kind: GcKind::Blocking,
        reason: GcReason(0),
        start_utc_ns: BASE_NS,
        end_utc_ns: BASE_NS + 1_000_000,
        pause_ns: 1_000_000,
        duration_ns: 1_000_000,
        compacting: Some(true),
        heap: HeapStats {
            size: [10, 20, 30, 40, 50],
            ..HeapStats::default()
        },
    }
}

fn process_info() -> ProcessInfo {
    ProcessInfo::for_test(4812, "OrderService")
}

/// A writer over an in-memory store, driven directly (no thread) like the host's writer
/// loop would: ops in via `handle`, persistence via `flush`.
struct Rig {
    writer: Writer<Store>,
    stats: Arc<HostStats>,
}

impl Rig {
    fn start() -> Self {
        let stats = Arc::new(HostStats::default());
        let writer = Writer::new(
            Store::open_in_memory().expect("store"),
            Arc::clone(&stats),
            WriterConfig {
                flush_interval: Duration::from_millis(10),
            },
        );
        Self { writer, stats }
    }
}

/// Drains a queue of ops through the writer (mimics the queue drain of `Writer::run`).
fn drain(rig: &mut Rig, ops: impl IntoIterator<Item = StoreOp>) {
    for op in ops {
        rig.writer.handle(op);
    }
    rig.writer.flush().expect("flush");
}

/// The default session target plus the ops its thread announces at start.
fn session(flags: &TargetFlags) -> (SessionTarget, Vec<StoreOp>) {
    let id = target();
    let target = SessionTarget::new(
        id.clone(),
        ts(BASE_NS),
        GcSeries::new(id.clone()),
        EcSeries::new(id),
        flags.clone(),
    );
    let ops = vec![
        target.register_op(),
        target.attached_event(&process_info()),
        target.started_event(SessionId(1)),
    ];
    (target, ops)
}

#[test]
fn telemetry_flows_through_the_writer() {
    let mut rig = Rig::start();
    let flags = TargetFlags::new();
    let (mut session_target, ops) = session(&flags);
    drain(&mut rig, ops);

    let mut mapped = Vec::new();
    session_target.map(
        SessionItem::Telemetry(DotnetTelemetry::Gc(gc_completed(2))),
        &rig.stats,
        &mut |op| mapped.push(op),
    );
    drain(&mut rig, mapped);

    // Attach + GC event: target.attached (wall clock) and dotnet.gc (stream time).
    let id = target();
    let events = rig
        .writer
        .store()
        .events(&id, ts(0)..ts(i64::MAX))
        .expect("events");
    let kinds: Vec<&str> = events.iter().map(|event| event.kind.as_str()).collect();
    assert!(kinds.contains(&"target.attached"), "kinds: {kinds:?}");
    assert!(kinds.contains(&"session.started"), "kinds: {kinds:?}");
    let gc = events
        .iter()
        .find(|event| event.kind == "dotnet.gc")
        .expect("dotnet.gc event");
    assert_eq!(gc.data["gc_number"], serde_json::json!(7));
    assert_eq!(gc.data["reason"], serde_json::json!("AllocSmall"));

    // The gen2 heap-size point (30 bytes) landed at the GC's end time.
    let gc_series = GcSeries::new(id.clone());
    let gen2 = gc_series.descriptors()[2].clone();
    assert_eq!(gen2.metric(), "dotnet.gc.heap.size");
    assert_eq!(
        rig.writer
            .store()
            .points(gen2.id(), ts(0)..ts(i64::MAX))
            .expect("points"),
        [wolf_contract::Point {
            series: gen2.id(),
            ts: ts(BASE_NS + 1_000_000),
            value: 30.0,
        }]
    );
}

#[test]
fn stream_end_detaches_the_target_with_a_reason() {
    let mut rig = Rig::start();
    let flags = TargetFlags::new();
    let (mut session_target, ops) = session(&flags);
    drain(&mut rig, ops);

    let mut mapped = Vec::new();
    session_target.map(
        SessionItem::Ended(SessionEnd::StreamClosed),
        &rig.stats,
        &mut |op| mapped.push(op),
    );
    drain(&mut rig, mapped);
    assert!(flags.detached.load(Ordering::Relaxed));
    assert!(!flags.active.load(Ordering::Relaxed));

    let id = target();
    let events = rig
        .writer
        .store()
        .events(&id, ts(0)..ts(i64::MAX))
        .expect("events");
    let detached = events
        .iter()
        .find(|event| event.kind == "target.detached")
        .expect("detached event");
    assert_eq!(detached.data["reason"], serde_json::json!("exited"));

    // A stop requested by the host reports "stopped" instead of "exited".
    let mut rig = Rig::start();
    let flags = TargetFlags::new();
    flags.detaching.store(true, Ordering::Relaxed);
    let (mut target, ops) = session(&flags);
    drain(&mut rig, ops);
    let mut mapped = Vec::new();
    target.map(
        SessionItem::Ended(SessionEnd::StreamClosed),
        &rig.stats,
        &mut |op| mapped.push(op),
    );
    drain(&mut rig, mapped);
    let events = rig
        .writer
        .store()
        .events(&id, ts(0)..ts(i64::MAX))
        .expect("events");
    let detached = events
        .iter()
        .find(|event| event.kind == "target.detached")
        .expect("detached event");
    assert_eq!(detached.data["reason"], serde_json::json!("stopped"));
}

#[test]
fn a_stream_error_records_session_lost_and_detached() {
    let mut rig = Rig::start();
    let flags = TargetFlags::new();
    let (mut session_target, ops) = session(&flags);
    drain(&mut rig, ops);

    let error = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "pipe broke");
    let mut mapped = Vec::new();
    session_target.map(
        SessionItem::Ended(SessionEnd::Io(error)),
        &rig.stats,
        &mut |op| mapped.push(op),
    );
    drain(&mut rig, mapped);
    assert!(flags.detached.load(Ordering::Relaxed));

    let id = target();
    let events = rig
        .writer
        .store()
        .events(&id, ts(0)..ts(i64::MAX))
        .expect("events");
    let kinds: Vec<&str> = events.iter().map(|event| event.kind.as_str()).collect();
    assert!(kinds.contains(&"session.lost"), "kinds: {kinds:?}");
    assert!(kinds.contains(&"target.detached"), "kinds: {kinds:?}");
    let lost = events
        .iter()
        .find(|event| event.kind == "session.lost")
        .expect("session.lost event");
    assert_eq!(lost.data["kind"], serde_json::json!("telemetry"));
    assert!(
        lost.data["reason"]
            .as_str()
            .expect("reason")
            .contains("pipe broke")
    );
}

#[test]
fn self_telemetry_reports_wolf_series() {
    let mut rig = Rig::start();
    let host = TargetId::new(1, 1_760_843_645, "srv-a").expect("host target");
    let telemetry = SelfTelemetry::new(host.clone());
    let events_received = telemetry.descriptors()[0].id();
    let events_dropped = telemetry.descriptors()[1].id();
    // The host posts its own telemetry straight into the writer.
    let mut ops = vec![StoreOp::Register {
        target: host.clone(),
        first_seen: ts(BASE_NS),
        descriptors: telemetry.descriptors().to_vec().into_boxed_slice(),
    }];
    let totals = SessionStatsSnapshot {
        events: 42,
        dropped: 1,
        bytes: 4096,
        ..Default::default()
    };
    ops.extend(
        telemetry
            .points(ts(BASE_NS + 1_000), &totals, 1_000_000)
            .into_iter()
            .map(StoreOp::Point),
    );
    drain(&mut rig, ops);

    let received = rig
        .writer
        .store()
        .points(events_received, ts(0)..ts(i64::MAX))
        .expect("received points");
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].value, 42.0);
    let dropped = rig
        .writer
        .store()
        .points(events_dropped, ts(0)..ts(i64::MAX))
        .expect("dropped points");
    assert_eq!(dropped[0].value, 1.0);

    // The host registered itself as a target.
    assert_eq!(
        rig.writer.store().targets().expect("targets"),
        [wolf_storage::TargetInfo {
            id: host,
            first_seen: ts(BASE_NS),
        }]
    );
}
