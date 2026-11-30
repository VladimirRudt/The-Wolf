//! Host-wide counters (self-telemetry, D11), shared between the writer, the sampler,
//! the session threads and the host thread.

use std::sync::atomic::{AtomicU64, Ordering};

/// Host-side counters, updated on the worker threads, read by the host for reports.
#[derive(Debug, Default)]
pub struct HostStats {
    pub points_written: AtomicU64,
    pub events_written: AtomicU64,
    pub batches: AtomicU64,
    /// Counter samples the catalogue doesn't track, or with broken layout/units.
    pub counters_skipped: AtomicU64,
    /// Dead or unreadable processes found by the sampler.
    pub sample_errors: AtomicU64,
}

impl HostStats {
    /// A consistent-enough copy for reporting (Relaxed; updated once per flush).
    pub fn snapshot(&self) -> HostStatsSnapshot {
        HostStatsSnapshot {
            points_written: self.points_written.load(Ordering::Relaxed),
            events_written: self.events_written.load(Ordering::Relaxed),
            batches: self.batches.load(Ordering::Relaxed),
            counters_skipped: self.counters_skipped.load(Ordering::Relaxed),
            sample_errors: self.sample_errors.load(Ordering::Relaxed),
        }
    }
}

/// Plain copy of [`HostStats`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct HostStatsSnapshot {
    pub points_written: u64,
    pub events_written: u64,
    pub batches: u64,
    pub counters_skipped: u64,
    pub sample_errors: u64,
}
