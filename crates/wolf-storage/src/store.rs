//! The storage trait: the single seam between collectors/host and persistence
//! (`docs/architecture.md` §4). Collectors never persist long-term; the host routes
//! everything through here.

use std::ops::Range;

use wolf_contract::{Event, Point, SeriesDescriptor, SeriesId, TargetId, Timestamp};

use crate::{Error, Result};

/// A target the store knows about, with when it was first seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetInfo {
    pub id: TargetId,
    pub first_seen: Timestamp,
}

/// One row of the artifact index (`docs/architecture.md` §4, `collector-dotnet.md`
/// §6.4): where an artifact file lives and what its capture measured. The file itself
/// is self-contained; this index exists so tools can list and filter artifacts without
/// opening them.
#[derive(Debug, Clone, PartialEq)]
pub struct ArtifactRow {
    /// File name, relative to the artifact store (the artifact directory).
    pub path: String,
    /// Artifact kind, defined by the collector (e.g. `briefcase`).
    pub kind: String,
    pub target: TargetId,
    pub ts: Timestamp,
    pub command_id: Option<String>,
    pub reason: String,
    pub size_bytes: u64,
    pub objects: u64,
    pub pause_ms: f64,
}

/// One row of the per-type stats table (P2-5): what one snapshot held, aggregated by
/// type name. Small result tables — the analysis engine computes them; tools query
/// them instead of walking the heap file. Keyed on (artifact, type name):
/// re-recording an artifact's stats replaces the old rows.
#[derive(Debug, Clone, PartialEq)]
pub struct SnapshotTypeRow {
    /// The artifact the stats belong to (a `.briefcase` file name, like
    /// [`ArtifactRow::path`]; plain varchar — analyzed files need not be indexed).
    pub artifact: String,
    pub type_name: String,
    pub objects: u64,
    pub shallow_bytes: u64,
    pub retained_bytes: Option<u64>,
}

/// One row of the series catalogue: which metric a series id carries, for which target.
/// `labels` is the descriptor's label map as stored (JSON text).
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesRow {
    pub id: SeriesId,
    pub target: TargetId,
    pub metric: String,
    /// Label map serialized as JSON (e.g. `{"generation":"gen2"}`), `{}` when label-less.
    pub labels: String,
    pub unit: String,
}

/// How much of the host machine the embedded engine may use. DuckDB's own defaults are
/// one thread per core and ~80% of RAM — right for an analytics workstation, wrong for a
/// collector that must not disturb the processes it watches. The defaults are small on
/// purpose; raise them only on a dedicated box.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// DuckDB worker threads.
    pub threads: u32,
    /// Engine memory limit, in MiB. Insert buffering and checkpoints share it; exceeding
    /// it spills to disk, it does not fail.
    pub memory_limit_mib: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            threads: 2,
            memory_limit_mib: 512,
        }
    }
}

/// The read side of the store: the queries tools and reports need. Implemented by both
/// [`Store`] (the writer is the only safe reader while the host runs — the watch view's
/// queries are answered through it) and [`crate::QueryStore`] (reads after the host
/// stops). Reports like the situation gatherer are generic over it.
pub trait ReadStore {
    /// All registered targets, oldest first.
    fn targets(&self) -> Result<Vec<TargetInfo>>;

    /// Every series the store knows. `labels` comes back as stored (JSON text).
    fn series(&self) -> Result<Vec<SeriesRow>>;

    /// Points of one series with `range.start <= ts < range.end`, time-ordered.
    fn points(&self, series: SeriesId, range: Range<Timestamp>) -> Result<Vec<Point>>;

    /// Events of one target with `range.start <= ts < range.end`, time-ordered.
    fn events(&self, target: &TargetId, range: Range<Timestamp>) -> Result<Vec<Event>>;

    /// The artifact index, newest first.
    fn artifacts(&self) -> Result<Vec<ArtifactRow>>;

    /// One artifact's per-type aggregates, name order.
    fn snapshot_types(&self, artifact: &str) -> Result<Vec<SnapshotTypeRow>>;
}

/// Durable store for points, events and target metadata. All methods are synchronous
/// (D13); the host's writer thread is the single writer of the store file.
pub trait Storage: ReadStore + Send {
    /// Registers a target, ignoring re-registration (first seen wins).
    fn register_target(&mut self, target: TargetId, first_seen: Timestamp) -> Result<()>;

    /// Registers series descriptors, ignoring ones already present. The descriptor's
    /// target must be registered first — `series.target` references `targets.id`.
    fn register_series(&mut self, descriptors: &[SeriesDescriptor]) -> Result<()>;

    /// Appends a batch of points. The hot path: no per-point allocation in the store —
    /// the DuckDB backend uses the appender API. Batching is the caller's job: one call
    /// is one flush, so hosts should accumulate points from all sources and append them
    /// together rather than trickle single rows.
    fn insert_points(&mut self, points: &[Point]) -> Result<()>;

    /// Appends a batch of events; same batching rules as [`Storage::insert_points`].
    fn insert_events(&mut self, events: &[Event]) -> Result<()>;

    /// Indexes one artifact file. Idempotent on `path`: re-indexing the same file is a
    /// no-op.
    fn index_artifact(&mut self, artifact: &ArtifactRow) -> Result<()>;

    /// Records one artifact's per-type aggregates (P2-5). Re-recording the same
    /// artifact replaces the old rows (keyed on artifact + type name), so re-running
    /// analysis never duplicates them.
    fn insert_snapshot_types(&mut self, rows: &[SnapshotTypeRow]) -> Result<()>;
}

/// Parses a stored target id; a corrupt row fails the query instead of being silently
/// dropped.
pub(crate) fn parse_target(text: &str) -> Result<TargetId> {
    text.parse()
        .map_err(|e| Error::Contract(format!("stored target id {text:?}: {e}")))
}
