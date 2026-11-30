//! The process sampler against the test process itself: attach registers the series,
//! the tick samples live targets and emits points, a dead pid is counted and
//! deactivated. The sampler is driven directly — no thread needed.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use wolf_contract::{TargetId, Timestamp};
use wolf_host::{HostStats, ProcessIn, ProcessTarget, Sampler, StoreOp};

const BASE_NS: i64 = 1_760_843_645_000_000_000;

fn attach(sampler: &mut Sampler, pid: u32, ops: &mut Vec<StoreOp>) -> Arc<AtomicBool> {
    let id = TargetId::new(pid, 1_760_843_645, "srv-a").expect("target");
    let active = Arc::new(AtomicBool::new(true));
    sampler.handle(
        ProcessIn::Attach(Box::new(ProcessTarget::new(
            id,
            Timestamp::from_nanos(BASE_NS),
            pid,
            Arc::clone(&active),
        ))),
        &mut |op| ops.push(op),
    );
    active
}

fn points(ops: &[StoreOp]) -> usize {
    ops.iter()
        .filter(|op| matches!(op, StoreOp::Point(_)))
        .count()
}

#[test]
fn attach_registers_and_the_tick_samples_live_targets() {
    let stats = Arc::new(HostStats::default());
    let mut sampler = Sampler::new(Duration::from_secs(60), 1, Arc::clone(&stats));
    let mut ops = Vec::new();
    let active = attach(&mut sampler, std::process::id(), &mut ops);

    // The attach registers the target and its process.* series.
    let [
        StoreOp::Register {
            target,
            descriptors,
            ..
        },
    ] = ops.as_slice()
    else {
        panic!("an attach emits exactly one register op, got {ops:?}");
    };
    assert_eq!(target.pid(), std::process::id());
    assert!(!descriptors.is_empty());

    // The first tick samples right away; the next one is not due yet.
    sampler.tick(&mut |op| ops.push(op));
    assert!(
        points(&ops) >= 3,
        "rss, private and virtual at least: {ops:?}"
    );
    let after_first = ops.len();
    sampler.tick(&mut |op| ops.push(op));
    assert_eq!(ops.len(), after_first, "the interval gates sampling");
    assert!(active.load(Ordering::Relaxed));
    assert_eq!(stats.sample_errors.load(Ordering::Relaxed), 0);
}

#[test]
fn a_dead_pid_is_counted_and_deactivated() {
    let stats = Arc::new(HostStats::default());
    let mut sampler = Sampler::new(Duration::from_secs(60), 1, Arc::clone(&stats));
    let mut ops = Vec::new();
    // Not a live process on any OS we run on.
    let active = attach(&mut sampler, 0x00FF_FFFE, &mut ops);

    sampler.tick(&mut |op| ops.push(op));
    assert_eq!(points(&ops), 0, "a dead pid produces no samples");
    assert!(!active.load(Ordering::Relaxed), "deactivated after failure");
    assert_eq!(stats.sample_errors.load(Ordering::Relaxed), 1);
}
