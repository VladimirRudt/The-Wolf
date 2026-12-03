//! .NET collector: discovery, EventPipe sessions, GC telemetry, heap snapshot capture.
//!
//! GC telemetry (`docs/collector-dotnet.md` §3.2), on the session source's thread:
//!
//! ```text
//! wolf_nettrace::Event → GcTracker → DotnetTelemetry → (session channel) → to_contract → storage
//! ```
//!
//! [`GcCorrelator`] groups the runtime's GC events into one [`GcCompleted`] per GC;
//! [`GcTracker`] adds the gen0 summary; [`to_contract`] maps the result to the metric and
//! event names of the catalogue (§4). EventCounters (`System.Runtime`, §3.3) need no
//! correlation: [`decode_counter`] yields one [`EcEvent`] per sample, and [`EcSeries`]
//! maps it to the catalogue's timer series.

mod alloc;
mod capture;
mod contract;
mod correlator;
mod ec_events;
mod events_decoding;
mod gc;
mod gc_events;
mod gen_zero_summary;
mod heap_dump;

pub use alloc::{
    AllocAggregator, AllocEvent, AllocRow, AllocTick, MethodLoad, ResolvedAlloc, SymbolTable,
    decode_alloc_event,
};
pub use capture::{CaptureFault, CaptureItem, HeapDumpCapture};
pub use contract::{ContractMapper, DotnetTelemetry, EcSeries, GC_EVENT, GEN0_SUMMARY_EVENT, GcSeries, GcSeriesIds};
pub use correlator::{CorrelatorStats, GcCorrelator};
pub use ec_events::{CounterType, EcEvent, EcString, EcStringPool, decode_counter};
pub use events_decoding::Decoded;
pub use gc::{GENERATIONS, GcCompleted, GcKind, GcReason, HeapStats};
pub use gen_zero_summary::{Gen0Summary, add_gen0};
pub use heap_dump::{
    ARTIFACT_KIND_BRIEFCASE, COMMAND_HEAP_SNAPSHOT, EVENT_SNAPSHOT_FAILED, EVENT_SNAPSHOT_FINISHED,
    EVENT_SNAPSHOT_STARTED, GC_HEAP_SNAPSHOT_KEYWORDS, GENERATION_RANGES_KEYWORD,
    HEAP_DUMP_KEYWORDS, HEAP_DUMP_PROVIDER, HeapDumpEvent, TYPE_FLUSH_PROVIDER,
    decode_heap_dump_event,
};
