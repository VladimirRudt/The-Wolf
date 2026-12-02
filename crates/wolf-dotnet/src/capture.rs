//! The heap-dump state machine (`docs/collector-dotnet.md` §6.2): which events belong to
//! the snapshot, and when it is complete. I/O-free — the session thread feeds events and
//! spools what comes out.
//!
//! Completion (`EventPipeDotNetHeapDumper`): the dump GC is the first gen2 non-background
//! GC the session sees (`GCHeapCollect` induces it promptly); its `GCEnd` — surfaced by
//! the correlator — completes the dump. The correlator also measures the pause, from the
//! same suspend/restart events the telemetry session uses.
//!
//! Integrity (`DotNetHeapDumpGraphReader`): `GCBulkNode`/`GCBulkEdge` block indexes must
//! be consecutive from the first block seen. A gap means the runtime shed a block; the
//! graph would be silently wrong, so the capture fails.

use wolf_nettrace::Event;

use crate::correlator::GcCorrelator;
use crate::events_decoding::Decoded;
use crate::gc::{GcCompleted, GcKind};
use crate::gc_events::{GcEvent, decode_gc_event};
use crate::heap_dump::{HeapDumpEvent, decode_heap_dump_event};

/// What the session thread does with one decoded event: spool it, or finish.
#[derive(Debug)]
pub enum CaptureItem {
    /// A dump event to append to the spool.
    Dump(HeapDumpEvent),
    /// The dump GC completed: the snapshot has all its data. Carries the GC itself —
    /// its `pause_ns` is the snapshot's cost, recorded in `dotnet.snapshot.finished`.
    Complete(GcCompleted),
}

/// A capture that cannot produce a valid snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureFault {
    /// A `GCBulkNode`/`GCBulkEdge` block index skipped: the runtime shed blocks.
    BlockGap {
        blocks: &'static str,
        expected: u32,
        got: u32,
    },
}

impl std::fmt::Display for CaptureFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BlockGap {
                blocks,
                expected,
                got,
            } => write!(
                f,
                "{blocks} block gap: expected index {expected}, got {got}"
            ),
        }
    }
}

impl std::error::Error for CaptureFault {}

/// The dump session's decode state. Feed every parser event; spool every
/// [`CaptureItem::Dump`]; stop the session on [`CaptureItem::Complete`].
#[derive(Debug, Default)]
pub struct HeapDumpCapture {
    correlator: GcCorrelator,
    /// The dump GC's number, from its `GCStart` (first gen2 non-background GC).
    dump_gc: Option<u32>,
    /// Last node/edge block indexes, for the continuity check.
    node_index: Option<u32>,
    edge_index: Option<u32>,
    /// Dump events we should have read but couldn't (counted, not fatal — ground rule 4).
    unreadable: u64,
    /// The session produced dump evidence (the dump GC's start or any dump event).
    saw_dump_data: bool,
}

impl HeapDumpCapture {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn saw_dump_data(&self) -> bool {
        self.saw_dump_data
    }

    pub fn unreadable(&self) -> u64 {
        self.unreadable
    }

    pub fn on_event(
        &mut self,
        event: &Event<'_>,
        emit: &mut impl FnMut(CaptureItem),
    ) -> Result<(), CaptureFault> {
        // The dump GC: first gen2 non-background GC (`EventPipeDotNetHeapDumper`).
        if let Decoded::Value(GcEvent::Start {
            number,
            generation: 2,
            kind,
            ..
        }) = decode_gc_event(event)
        {
            if kind != GcKind::Background && self.dump_gc.is_none() {
                self.dump_gc = Some(number);
                self.saw_dump_data = true;
            }
        }
        let dump_gc = self.dump_gc;
        self.correlator.on_event(event, &mut |gc| {
            if Some(gc.number) == dump_gc {
                emit(CaptureItem::Complete(gc));
            }
        });
        match decode_heap_dump_event(event) {
            Decoded::Other => {}
            Decoded::Unreadable => self.unreadable += 1,
            Decoded::Value(dump) => {
                match &dump {
                    HeapDumpEvent::Nodes { index, .. } => {
                        Self::continuity(&mut self.node_index, *index, "GCBulkNode")?;
                    }
                    HeapDumpEvent::Edges { index, .. } => {
                        Self::continuity(&mut self.edge_index, *index, "GCBulkEdge")?;
                    }
                    _ => {}
                }
                self.saw_dump_data = true;
                emit(CaptureItem::Dump(dump));
            }
        }
        Ok(())
    }

    /// Block indexes run consecutively from the first block seen
    /// (`DotNetHeapDumpGraphReader.GetNextNode`).
    fn continuity(
        last: &mut Option<u32>,
        index: u32,
        blocks: &'static str,
    ) -> Result<(), CaptureFault> {
        if let Some(previous) = *last {
            let expected = previous + 1;
            if index != expected {
                return Err(CaptureFault::BlockGap {
                    blocks,
                    expected,
                    got: index,
                });
            }
        }
        *last = Some(index);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The capture logic is event-driven; the GC wiring is exercised end to end by the
    // host's live capture (P2-1). Here we cover the block-continuity fault, which
    // decides pass/fail of a snapshot.
    #[test]
    fn a_block_gap_is_a_fault() {
        let mut last = None;
        HeapDumpCapture::continuity(&mut last, 7, "GCBulkNode")
            .expect("first block sets the baseline");
        HeapDumpCapture::continuity(&mut last, 8, "GCBulkNode").expect("consecutive");
        assert_eq!(
            HeapDumpCapture::continuity(&mut last, 10, "GCBulkNode"),
            Err(CaptureFault::BlockGap {
                blocks: "GCBulkNode",
                expected: 9,
                got: 10,
            })
        );
    }
}
