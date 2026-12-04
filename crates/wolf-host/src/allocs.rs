//! Allocation sampling capture (P3-2/P3-3): runs the [`alloc_session_config`] session
//! for a fixed duration, then stops it and keeps reading — the rundown events that name
//! already-JITted methods arrive only after the stop. Ticks also fill a per-second
//! ring of small/LOH sampled bytes: the gen0/LOH reconstruction between GCs (P3-3).

use std::thread;
use std::time::{Duration, Instant};

use wolf_dotnet::{
    AllocAggregator, AllocEvent, Decoded, ResolvedAlloc, SymbolTable, decode_alloc_event,
};
use wolf_nettrace::NettraceParser;

use crate::attach::{alloc_session_config, connect};
use crate::stream::{Flow, Pump, StreamEnd, read_stream};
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

/// Longest one sampling run: the session is Verbose with stackwalks — the most expensive
/// session kind for the target — so a mistyped duration must not run for hours.
const MAX_DURATION: Duration = Duration::from_secs(300);

/// Samples allocations of `pid` for `duration` (capped at [`MAX_DURATION`]). Blocks for
/// `duration` plus the rundown (a few seconds); the telemetry session, if any, is
/// unaffected.
pub fn capture_allocs(
    pid: u32,
    duration: Duration,
    handle: &tokio::runtime::Handle,
) -> Result<AllocCapture> {
    let duration = duration.min(MAX_DURATION);
    let client = connect(pid)?;
    let session = client.start_session(&alloc_session_config())?;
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
    let _ = handle.block_on(client.stop_session(session_id));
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
    let end = read_stream(session, &mut parser, &mut |pump| {
        if let Pump::Event(event) = pump {
            if event.metadata.provider == "Microsoft-Windows-DotNETRuntimeRundown" {
                rundown_events += 1;
            }
            // One decode per event; the aggregator consumes the decoded value.
            let decoded = decode_alloc_event(&event);
            if let Decoded::Value(AllocEvent::Tick(tick)) = &decoded {
                let ts = first_ts.get_or_insert(event.time_utc_ns());
                let second = ((event.time_utc_ns() - *ts) / 1_000_000_000) as u64;
                let (small, large) = if tick.large {
                    (0, tick.amount)
                } else {
                    (tick.amount, 0)
                };
                ring.record(second, small, large);
            }
            if matches!(decoded, Decoded::Value(AllocEvent::Method(_))) {
                methods += 1;
            }
            aggregator.on_decoded(decoded, event.stack, &mut symbols);
        }
        Flow::Continue
    });
    match end {
        StreamEnd::StreamClosed | StreamEnd::Stopped => {}
        StreamEnd::ParseError(error) => return Err(Error::Parse(error)),
        StreamEnd::Io(error) => return Err(Error::Io(error)),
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

/// Formats one capture as display lines (the CLI's `allocs` output and the watch view's
/// `allocs` command): header, per-second gen0/LOH estimate, top types, top stacks.
pub fn format_capture(capture: &AllocCapture, top: usize) -> Vec<String> {
    let mut lines = vec![format!(
        "sampled {} ticks, {:.1} MB total, {} methods ({} rundown events){}",
        capture.ticks,
        capture.rows.iter().map(|r| r.row.bytes).sum::<u64>() as f64 / 1e6,
        capture.methods,
        capture.rundown_events,
        if capture.unreadable > 0 {
            format!(", {} unreadable events", capture.unreadable)
        } else {
            String::new()
        },
    )];

    let per_second = capture.ring.per_second();
    if !per_second.is_empty() {
        lines.push(String::new());
        lines.push("SAMPLED RATE (per second, gen0 / LOH)".to_owned());
        for (second, small, large) in &per_second {
            lines.push(format!(
                "  +{second:>3}s  {:>8.1} / {:>8.1} MB",
                *small as f64 / 1e6,
                *large as f64 / 1e6,
            ));
        }
    }

    // Top types: aggregate the (type, stack) rows per type.
    let mut by_type: std::collections::HashMap<&str, (u64, u64)> = std::collections::HashMap::new();
    for row in &capture.rows {
        let entry = by_type.entry(row.type_name.as_str()).or_default();
        entry.0 += row.row.bytes;
        entry.1 += row.row.samples;
    }
    let mut by_type: Vec<_> = by_type.into_iter().collect();
    by_type.sort_by_key(|(_, (bytes, _))| std::cmp::Reverse(*bytes));
    lines.push(String::new());
    lines.push("TOP ALLOCATING TYPES".to_owned());
    lines.push(format!("{:>12} {:>10}  TYPE", "BYTES", "SAMPLES"));
    for (name, (bytes, samples)) in by_type.iter().take(top) {
        lines.push(format!(
            "{:>12} {:>10}  {}",
            human_bytes(*bytes),
            samples,
            name
        ));
    }

    lines.push(String::new());
    lines.push("TOP STACKS".to_owned());
    for row in capture.rows.iter().take(top) {
        lines.push(format!(
            "{:>12}  {}",
            human_bytes(row.row.bytes),
            row.type_name
        ));
        if row.frames.is_empty() {
            lines.push("    (no stack)".to_owned());
        }
        for frame in &row.frames {
            lines.push(format!("    {frame}"));
        }
    }
    lines
}

fn human_bytes(bytes: u64) -> String {
    const MIB: u64 = 1 << 20;
    const KIB: u64 = 1 << 10;
    if bytes >= MIB {
        format!("{:.1} MB", bytes as f64 / MIB as f64)
    } else if bytes >= KIB {
        format!("{:.1} KB", bytes as f64 / KIB as f64)
    } else {
        format!("{bytes} B")
    }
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
