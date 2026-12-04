//! The process sampler thread: OS memory of every live target on a fixed cadence
//! (`docs/collector-dotnet.md` §5). Attach messages arrive on a bounded channel; sampling
//! runs on the thread's own tick; registrations and points go to the writer queue.
//! Sampling itself is allocation-free (µs on Windows, small procfs reads on Linux); the
//! thread count is sampled on a slower cadence because it needs a system-wide walk on
//! Windows (`wolf_process::thread_count`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender};
use std::time::{Duration, Instant};

use wolf_contract::{TargetId, Timestamp};
use wolf_process::{ProcessSeries, sample, thread_count};

use crate::stats::HostStats;
use crate::writer::StoreOp;

/// Attaching a target is a message, not a method call. Detach needs no message — the
/// session thread clears the target's `active` flag and the sampler stops sampling it.
#[derive(Debug)]
pub enum ProcessIn {
    /// Watch a new target; its first sample happens on the next tick.
    Attach(Box<ProcessTarget>),
}

/// One watched process.
#[derive(Debug)]
pub struct ProcessTarget {
    pub id: TargetId,
    pub first_seen: Timestamp,
    pub pid: u32,
    series: ProcessSeries,
    /// Shared liveness: cleared by the session thread when the target detaches and by
    /// the sampler when the process is gone — the cheap liveness signal both already have.
    active: Arc<AtomicBool>,
    next: Instant,
    ticks: u32,
}

impl ProcessTarget {
    pub fn new(id: TargetId, first_seen: Timestamp, pid: u32, active: Arc<AtomicBool>) -> Self {
        Self {
            series: ProcessSeries::new(id.clone()),
            id,
            first_seen,
            pid,
            active,
            // Sample promptly after the attach, then on cadence.
            next: Instant::now(),
            ticks: 0,
        }
    }

    /// The shared liveness flag, for the host's reports.
    pub fn active(&self) -> &Arc<AtomicBool> {
        &self.active
    }
}

/// The OS-memory sampler. See the module docs.
#[derive(Debug)]
pub struct Sampler {
    targets: Vec<ProcessTarget>,
    interval: Duration,
    /// Sample the thread count every Nth sample of a target (expensive on Windows).
    threads_every: u32,
    stats: Arc<HostStats>,
}

impl Sampler {
    pub fn new(interval: Duration, threads_every: u32, stats: Arc<HostStats>) -> Self {
        Self {
            targets: Vec::new(),
            interval,
            threads_every,
            stats,
        }
    }

    /// An attach registers the target's `process.*` series with the writer, then starts
    /// sampling on the next tick.
    pub fn handle(&mut self, input: ProcessIn, emit: &mut dyn FnMut(StoreOp)) {
        match input {
            ProcessIn::Attach(target) => {
                emit(StoreOp::Register {
                    target: target.id.clone(),
                    first_seen: target.first_seen,
                    descriptors: target.series.descriptors().to_vec().into_boxed_slice(),
                });
                self.targets.push(*target);
            }
        }
    }

    /// Drops dead targets. Attaches are unbounded in watch mode (the process picker), so
    /// without this the Vec — and the per-tick iteration over it — would grow with
    /// lifetime attaches instead of live ones. Registrations are idempotent, so a target
    /// re-attaching after a sweep registers again.
    pub fn sweep(&mut self) {
        self.targets
            .retain(|target| target.active.load(Ordering::Relaxed));
    }

    /// The sampling loop: every due, still-live target once.
    pub fn tick(&mut self, emit: &mut dyn FnMut(StoreOp)) {
        let now = Instant::now();
        for index in 0..self.targets.len() {
            let target = &self.targets[index];
            if !target.active.load(Ordering::Relaxed) || target.next > now {
                continue;
            }
            self.targets[index].next = now + self.interval;
            self.sample(index, emit);
        }
    }

    fn sample(&mut self, index: usize, emit: &mut dyn FnMut(StoreOp)) {
        let target = &mut self.targets[index];
        target.ticks = target.ticks.wrapping_add(1);
        match sample(target.pid) {
            Ok(mut reading) => {
                if reading.threads.is_none() && target.ticks % self.threads_every == 0 {
                    reading.threads = thread_count(target.pid).ok();
                }
                let ts = Timestamp::now();
                for point in target.series.points(ts, &reading) {
                    emit(StoreOp::Point(point));
                }
            }
            Err(_) => {
                // Gone or unreadable: count it and stop polling this pid — the session
                // thread reports the actual detach over its stream.
                self.stats.sample_errors.fetch_add(1, Ordering::Relaxed);
                target.active.store(false, Ordering::Relaxed);
            }
        }
    }

    /// The sampler loop: handle attaches as they arrive, sample on the tick, end when
    /// the host drops the input channel (shutdown). Posts to the writer block when its
    /// queue is full — end-to-end backpressure.
    pub fn run(mut self, rx: Receiver<ProcessIn>, tx: SyncSender<StoreOp>) -> Self {
        /// Idle sleep cap; sampling is due-checked every pass.
        const TICK: Duration = Duration::from_millis(100);
        /// Dead targets are swept every 600 ticks (≈ 1 min).
        const SWEEP_EVERY_TICKS: u32 = 600;
        let mut emit = |op| {
            let _ = tx.send(op);
        };
        let mut ticks = 0u32;
        loop {
            match rx.recv_timeout(TICK) {
                Ok(input) => self.handle(input, &mut emit),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
            while let Ok(input) = rx.try_recv() {
                self.handle(input, &mut emit);
            }
            self.tick(&mut emit);
            ticks += 1;
            if ticks >= SWEEP_EVERY_TICKS {
                ticks = 0;
                self.sweep();
            }
        }
        self
    }
}
