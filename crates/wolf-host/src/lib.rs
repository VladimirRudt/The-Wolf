//! The collector host (P1-8): attaches to .NET processes, runs their telemetry sessions,
//! and routes points and events to storage (`docs/collector-dotnet.md` §2,
//! `docs/architecture.md` §4).
//!
//! Plain threads and bounded channels, no framework (D13):
//!
//! ```text
//! per target: session thread (EventSession → SessionDecoder → SessionTarget)
//!       │  posts StoreOps into the writer's bounded queue (a full queue is the
//!       │  backpressure point — the pipe fills, the runtime drops, the parser
//!       │  counts the sequence gaps)
//!       ▼
//! sampler thread ─────►  writer thread: batching + the single writer of
//!       │                storage.duckdb; also the only safe reader while the
//!       │                host runs (watch queries arrive as StoreOp::Query)
//!       └ samples OS memory of its targets on its own tick (thread count every 60th)
//!
//! main: attach, tokio driver (ctrl-c → flag), graceful detach:
//!       stop_session → runtime flushes → session threads end → senders drop →
//!       the writer drains and makes its final flush
//! ```
//!
//! `mrwolf watch` (P1-9) runs the same threads with a live terminal view: the writer
//! gets a [`Watch`] tap (it is the fan-in point, so one tap covers every target), and
//! the supervision loop renders charts and panels instead of printing the report line.
//! Called without pids, `watch` first shows a picker for targets.
//!
//! Resource accounting (bounded): per target a 256 KiB parser buffer; the writer queue
//! (`store_ring`); counter strings are rented from the EC pool (`wolf-dotnet`); batch
//! buffers keep steady-state capacity. Nothing in the data path grows with uptime.

mod allocs;
mod attach;
mod error;
mod host;
mod producers;
mod sampler;
mod situation;
mod snapshot;
mod stats;
mod telemetry;
mod watch;
mod writer;

pub use allocs::{AllocCapture, AllocRing, capture_allocs, format_capture};
pub use attach::{
    Attached, alloc_session_config, attach, heap_dump_session_config, host_name, target_id,
    telemetry_session_config, type_flush_session_config,
};
pub use error::{Error, Result};
pub use host::{HostConfig, HostReport, run};
pub use producers::session::{
    SessionDecoder, SessionEnd, SessionItem, SessionTarget, TargetFlags, run_session,
};
pub use producers::{SessionStats, SessionStatsSnapshot};
pub use sampler::{ProcessIn, ProcessTarget, Sampler};
pub use situation::gather_situation;
pub use snapshot::{
    CaptureSummary, SnapshotLimits, SnapshotManager, SnapshotOutcome, SnapshotReport,
    capture_heap_dump, unknown_types_warning,
};
pub use stats::{HostStats, HostStatsSnapshot};
pub use telemetry::SelfTelemetry;
pub use watch::{PickerResult, Watch, pick_targets};
pub use writer::{Query, QueryOp, QueryOutcome, QueryReply, StoreOp, Writer, WriterConfig};
