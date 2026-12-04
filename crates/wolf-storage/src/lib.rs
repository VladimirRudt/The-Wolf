//! Storage for telemetry, events and targets: one trait, a single-file DuckDB layout
//! behind it (`docs/architecture.md` §4, D7).
//!
//! - [`Store`] — the write path the host uses: one `storage.duckdb` file holding
//!   targets, series, points and events. No segmentation and no retention: data
//!   accumulates at full resolution. The host's writer thread is the single writer.
//! - [`QueryStore`] — the read side: attaches the store file read-only and answers
//!   queries over it, for use after the host stops or against a copy.
//!
//! The file is versioned in `wolf_meta` (D9); a file written by a newer build is
//! rejected on open. The trait stays backend-agnostic so DuckDB can be swapped
//! (ClickHouse, VictoriaMetrics) later.
//!
//! Synchronous like the rest of the data path (D13). Inserts are the hot path: they go
//! through DuckDB's appender in caller-sized batches with no per-row allocation, and the
//! engine is capped ([`Config`]) so it cannot crowd out the processes being watched.

mod duckdb;
mod error;
mod query;
mod store;

pub use duckdb::{STORAGE_FILE, Store};
pub use error::{Error, Result};
pub use query::QueryStore;
pub use store::{ArtifactRow, Config, ReadStore, SeriesRow, SnapshotTypeRow, Storage, TargetInfo};
