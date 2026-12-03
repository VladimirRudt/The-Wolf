//! Allocation sampling capture (P3-2/P3-3): runs the [`alloc_session_config`] session
//! for a fixed duration, then stops it and keeps reading — the rundown events that name
//! already-JITted methods arrive only after the stop. Ticks also fill a per-second
//! ring of small/LOH sampled bytes: the gen0/LOH reconstruction between GCs (P3-3).

use std::thread;
use std::time::{Duration, Instant};

use wolf_dotnet::{AllocAggregator, ResolvedAlloc, SymbolTable};
use wolf_nettrace::NettraceParser;

use crate::attach::{alloc_session_config, attach};
use crate::{Error, Result};

/// What one sampling run produced.
#[derive(Debug)]
pub struct AllocCapture {
    /// Aggregated (type, stack) rows, resolved and sorted by sampled bytes.
    pub rows: Vec<ResolvedAlloc>,
    /// Per-second sampled bytes (gen0/LOH reconstruction, P3-3).
    pub ring: AllocRing,
    pub ticks: u64,
    /// Method-load events decoded (JIT during the session + rundown at stop).
    pub methods: u64,
    /// Events seen from the rundown provider (any event id).
    pub rundown_events: u64,
    pub unreadable: u64,
}

/// Per-second sampled allocation bytes, in a bounded ring (P3-3): between two GCs the
/// heap counters don't move, but the allocation ticks do — summing them per second
/// reconstructs the gen0/LOH growth at tick frequency. Bounded: a slot is reused (and
/// zeroed) when a new second maps onto it.
#[derive(Debug)]
pub struct AllocRing {
    /// `(absolute second, small bytes, large bytes)`; `u64::MAX` = empty slot.
    slots: Box<[(u64, u64, u64)]>,
}

impl AllocRing {
    /// A ring holding `capacity` seconds.
    pub fn new(capacity: usize) -> Self {
        Self {
            slots: vec![(u64::MAX, 0, 0); capacity.max(1)].into_boxed_slice(),
        }
    }

    /// Adds sampled bytes of absolute second `second`.
    pub fn record(&mut self, second: u64, small: u64, large: u64) {
        let index = (second % self.slots.len() as u64) as usize;
        if self.slots[index].0 != second {
            self.slots[index] = (second, 0, 0);
        }
        self.slots[index].1 += small;
        self.slots[index].2 += large;
    }

    /// The seconds in order: `(absolute second, small bytes, large bytes)`.
    pub fn per_second(&self) -> Vec<(u64, u64, u64)> {
        let mut out: Vec<_> = self
            .slots
            .iter()
            .copied()
            .filter(|slot| slot.0 != u64::MAX)
            .collect();
        out.sort_by_key(|slot| slot.0);
        out
    }
}

/// Samples allocations of `pid` for `duration`. Blocks for `duration` plus the rundown
/// (a few seconds); the telemetry session, if any, is unaffected.
pub fn capture_allocs(
    pid: u32,
    duration: Duration,
    handle: &tokio::runtime::Handle,
) -> Result<AllocCapture> {
    let attached = attach(pid, handle)?;
    let session = attached.client.start_session(&alloc_session_config())?;
    let session_id = session.id();

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let reader = thread::Builder::new()
        .name(format!("wolf-allocs-{pid}"))
        .spawn(move || read_allocs(session, done_tx))?;

    let started = Instant::now();
    while started.elapsed() < duration {
        thread::sleep(Duration::from_millis(100));
    }
    // The stop makes the runtime emit the rundown (method names) and close the stream.
    let _ = handle.block_on(attached.client.stop_session(session_id));
    let capture = done_rx
        .recv_timeout(Duration::from_secs(30))
        .map_err(|_| Error::Snapshot("rundown did not complete".into()))?;
    let _ = reader.join();
    capture
}

/// The reader thread: parse until the stream closes, aggregate ticks, then resolve.
fn read_allocs(
    mut session: wolf_ipc::EventSession,
    done: std::sync::mpsc::Sender<Result<AllocCapture>>,
) {
    let _ = done.send(run_read(&mut session));
}

fn run_read(session: &mut wolf_ipc::EventSession) -> Result<AllocCapture> {
    let mut parser = NettraceParser::new();
    let mut aggregator = AllocAggregator::default();
    let mut symbols = SymbolTable::default();
    let mut first_ts = None;
    let mut methods = 0u64;
    let mut rundown_events = 0u64;
    let mut ring = AllocRing::new(3600);
    loop {
        let n = session.read_chunk(parser.spare())?;
        if n == 0 {
            break;
        }
        let result = parser.commit(n, |event| {
            if event.metadata.provider == "Microsoft-Windows-DotNETRuntimeRundown" {
                rundown_events += 1;
            }
            if let wolf_dotnet::Decoded::Value(wolf_dotnet::AllocEvent::Tick(tick)) =
                wolf_dotnet::decode_alloc_event(&event)
            {
                let ts = first_ts.get_or_insert(event.time_utc_ns());
                let second = ((event.time_utc_ns() - *ts) / 1_000_000_000) as u64;
                let (small, large) = if tick.large {
                    (0, tick.amount)
                } else {
                    (tick.amount, 0)
                };
                ring.record(second, small, large);
            }
        if let wolf_dotnet::Decoded::Value(wolf_dotnet::AllocEvent::Method(_)) =
            wolf_dotnet::decode_alloc_event(&event)
        {
            methods += 1;
        }
        aggregator.on_event(&event, &mut symbols);
        });
        if let Err(error) = result {
            return Err(Error::Parse(error));
        }
    }
    symbols.finish();
    Ok(AllocCapture {
        rows: aggregator.resolve(&symbols),
        ring,
        ticks: aggregator.ticks,
        methods,
        rundown_events,
        unreadable: aggregator.unreadable,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_accumulates_per_second() {
        let mut ring = AllocRing::new(8);
        ring.record(100, 10, 0);
        ring.record(100, 5, 1);
        ring.record(103, 7, 0);
        ring.record(97, 3, 0); // out of order within the span still lands
        assert_eq!(
            ring.per_second(),
            vec![(97, 3, 0), (100, 15, 1), (103, 7, 0)]
        );
    }

    #[test]
    fn ring_reuses_slots_after_a_full_turn() {
        let mut ring = AllocRing::new(4);
        for second in 0..4 {
            ring.record(second, second + 1, 0);
        }
        ring.record(4, 40, 0); // evicts second 0
        ring.record(5, 50, 0); // evicts second 1
        assert_eq!(
            ring.per_second(),
            vec![(2, 3, 0), (3, 4, 0), (4, 40, 0), (5, 50, 0)]
        );
    }
}
