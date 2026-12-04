//! Single-file DuckDB store (`docs/architecture.md` §4.1): everything — targets, series,
//! points, events, `wolf_meta` — lives in one `storage.duckdb` file. The host's writer
//! thread owns the [`Store`] and is the single writer; cross-session reads are plain
//! queries, no unioning.
//!
//! No segmentation and no retention: points and events accumulate at full resolution
//! until the file is deleted. DuckDB files never shrink, but with no deletion the
//! high-water mark is simply the data size.
//!
//! The read side used after the host stops is [`crate::QueryStore`]; this type is the
//! write path and the only safe reader while the host runs.

use std::fmt::Write as _;
use std::ops::Range;
use std::path::Path;
use std::str;

use duckdb::{Connection, params};
use wolf_contract::{Event, Point, SeriesDescriptor, SeriesId, TargetId, Timestamp, Unit};

use crate::store::parse_target;
use crate::{
    ArtifactRow, Error, ReadStore, Result, SeriesRow, SnapshotTypeRow, Storage, TargetInfo,
};

/// Scratch capacity beyond this is handed back to the allocator after a batch: one rogue
/// payload (a huge `data` document) must not pin its allocation for the life of the store.
const MAX_SCRATCH_BYTES: usize = 1 << 20;

/// Serialized forms for the insert path: target id text and JSON payload bytes. Owned by
/// the store, cleared per row, reused across every batch — after the first batches these
/// hold steady-state capacity and inserts allocate nothing.
#[derive(Debug, Default)]
struct Scratch {
    target: String,
    json: Vec<u8>,
}

impl Scratch {
    /// Re-serialize `target` and `payload`, then hand out the borrowed pair for one
    /// appender row. The borrows end with the row; the capacity stays.
    fn row<'a>(
        &'a mut self,
        target: &TargetId,
        payload: &impl serde::Serialize,
    ) -> Result<(&'a str, &'a str)> {
        self.target.clear();
        write!(self.target, "{target}").expect("writing to a String is infallible");
        self.json.clear();
        serde_json::to_writer(&mut self.json, payload)?;
        Ok((
            self.target.as_str(),
            str::from_utf8(&self.json).expect("serde_json emits UTF-8"),
        ))
    }

    /// Drop excess capacity after a batch (see [`MAX_SCRATCH_BYTES`]).
    fn release_burst(&mut self) {
        if self.json.capacity() > MAX_SCRATCH_BYTES {
            self.json = Vec::new();
        }
    }
}

/// Serializes a unit to its catalogue string (`"bytes"`, `"count"`, …; unknown units as
/// their raw text). Reuses the contract's serde rules so storage and wire agree.
fn unit_text(unit: &Unit) -> Result<String> {
    let value = serde_json::to_value(unit)?;
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| Error::Contract(format!("unit does not serialize to a string: {value}")))
}

/// The store file inside the host's `--db` directory.
pub const STORAGE_FILE: &str = "storage.duckdb";

/// Version of the on-disk layout, recorded in `wolf_meta` (D9): a file written by a
/// newer build is rejected on open; older versions migrate (see `check_schema_version`).
///
/// v2: added the `artifacts` index table.
/// v3: added the `snapshot_types` analysis table (P2-5).
const SCHEMA_VERSION: u32 = 3;

/// The whole schema. Constraints live only where they are cheap: `series.target`
/// references `targets.id`. The append-hot `points` and `events` tables stay keyless —
/// the single writer keeps their references valid and any index would tax every row.
const DDL: &str = "
CREATE TABLE IF NOT EXISTS wolf_meta (
    key   VARCHAR PRIMARY KEY,
    value VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS targets (
    id            VARCHAR PRIMARY KEY,
    first_seen_ns BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS series (
    id     BIGINT PRIMARY KEY,
    target VARCHAR NOT NULL REFERENCES targets (id),
    metric VARCHAR NOT NULL,
    labels VARCHAR NOT NULL,
    unit   VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS points (
    series_id BIGINT NOT NULL,
    ts_utc_ns BIGINT NOT NULL,
    value     DOUBLE  NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
    ts_utc_ns BIGINT  NOT NULL,
    target    VARCHAR NOT NULL,
    kind      VARCHAR NOT NULL,
    data      VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS artifacts (
    path       VARCHAR PRIMARY KEY,
    kind       VARCHAR NOT NULL,
    target     VARCHAR NOT NULL,
    ts_utc_ns  BIGINT  NOT NULL,
    command_id VARCHAR,
    reason     VARCHAR NOT NULL,
    size_bytes BIGINT  NOT NULL,
    objects    BIGINT  NOT NULL,
    pause_ms   DOUBLE  NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshot_types (
    artifact       VARCHAR NOT NULL,
    type_name      VARCHAR NOT NULL,
    objects        BIGINT  NOT NULL,
    shallow_bytes  BIGINT  NOT NULL,
    retained_bytes BIGINT,
    PRIMARY KEY (artifact, type_name)
);
";

/// A DuckDB store over one file: one connection, all tables in the primary catalog.
#[derive(Debug)]
pub struct Store {
    conn: Connection,
    scratch: Scratch,
}

impl Store {
    /// Opens (creating if needed) the store file at `path`. Small engine footprint: two
    /// DuckDB threads and 512 MiB by default; raise via [`Self::open_with`] on a
    /// dedicated box.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(path, crate::Config::default())
    }

    /// Opens with explicit resource limits.
    pub fn open_with(path: impl AsRef<Path>, config: crate::Config) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Self::init(Connection::open(path)?, config)
    }

    /// In-memory store: unit tests and ephemeral runs.
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with(crate::Config::default())
    }

    /// In-memory store with explicit resource limits.
    pub fn open_in_memory_with(config: crate::Config) -> Result<Self> {
        Self::init(Connection::open_in_memory()?, config)
    }

    fn init(conn: Connection, config: crate::Config) -> Result<Self> {
        conn.execute_batch(&format!(
            "SET preserve_insertion_order = false;
             SET threads = {};
             SET memory_limit = '{}MiB';",
            config.threads, config.memory_limit_mib
        ))?;
        conn.execute_batch(DDL)?;
        check_schema_version(&conn)?;
        Ok(Self {
            conn,
            scratch: Scratch::default(),
        })
    }
}

impl ReadStore for Store {
    fn targets(&self) -> Result<Vec<TargetInfo>> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, first_seen_ns FROM targets ORDER BY first_seen_ns")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        let mut targets = Vec::new();
        for row in rows {
            let (id, first_seen_ns) = row?;
            targets.push(TargetInfo {
                id: parse_target(&id)?,
                first_seen: Timestamp::from_nanos(first_seen_ns),
            });
        }
        Ok(targets)
    }

    fn series(&self) -> Result<Vec<SeriesRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, target, metric, labels, unit FROM series ORDER BY target, metric",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (id, target, metric, labels, unit) = row?;
            out.push(SeriesRow {
                id: SeriesId(id as u64),
                target: parse_target(&target)?,
                metric,
                labels,
                unit,
            });
        }
        Ok(out)
    }

    fn points(&self, series: SeriesId, range: Range<Timestamp>) -> Result<Vec<Point>> {
        let mut stmt = self.conn.prepare(
            "SELECT ts_utc_ns, value FROM points
             WHERE series_id = ? AND ts_utc_ns >= ? AND ts_utc_ns < ?
             ORDER BY ts_utc_ns",
        )?;
        let rows = stmt.query_map(
            params![
                series.0 as i64,
                range.start.as_nanos(),
                range.end.as_nanos()
            ],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?)),
        )?;
        let mut points = Vec::new();
        for row in rows {
            let (ts, value) = row?;
            points.push(Point {
                series,
                ts: Timestamp::from_nanos(ts),
                value,
            });
        }
        Ok(points)
    }

    fn events(&self, target: &TargetId, range: Range<Timestamp>) -> Result<Vec<Event>> {
        let mut stmt = self.conn.prepare(
            "SELECT ts_utc_ns, kind, data FROM events
             WHERE target = ? AND ts_utc_ns >= ? AND ts_utc_ns < ?
             ORDER BY ts_utc_ns",
        )?;
        let rows = stmt.query_map(
            params![
                target.to_string(),
                range.start.as_nanos(),
                range.end.as_nanos()
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )?;
        let mut events = Vec::new();
        for row in rows {
            let (ts, kind, data) = row?;
            events.push(Event {
                ts: Timestamp::from_nanos(ts),
                target: target.clone(),
                kind,
                data: serde_json::from_str(&data)?,
            });
        }
        Ok(events)
    }

    fn artifacts(&self) -> Result<Vec<ArtifactRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT path, kind, target, ts_utc_ns, command_id, reason, size_bytes, objects, pause_ms
             FROM artifacts ORDER BY ts_utc_ns DESC",
        )?;
        let rows = stmt.query_map([], raw_artifact_row)?;
        let mut artifacts = Vec::new();
        for row in rows {
            artifacts.push(row?.try_into()?);
        }
        Ok(artifacts)
    }

    fn snapshot_types(&self, artifact: &str) -> Result<Vec<SnapshotTypeRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT artifact, type_name, objects, shallow_bytes, retained_bytes
             FROM snapshot_types WHERE artifact = ? ORDER BY type_name",
        )?;
        let rows = stmt.query_map(params![artifact], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, Option<i64>>(4)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (artifact, type_name, objects, shallow_bytes, retained_bytes) = row?;
            out.push(SnapshotTypeRow {
                artifact,
                type_name,
                objects: objects as u64,
                shallow_bytes: shallow_bytes as u64,
                retained_bytes: retained_bytes.map(|bytes| bytes as u64),
            });
        }
        Ok(out)
    }
}

impl Storage for Store {
    fn register_target(&mut self, target: TargetId, first_seen: Timestamp) -> Result<()> {
        self.conn.execute(
            "INSERT INTO targets (id, first_seen_ns) VALUES (?, ?) ON CONFLICT DO NOTHING",
            params![target.to_string(), first_seen.as_nanos()],
        )?;
        Ok(())
    }

    fn register_series(&mut self, descriptors: &[SeriesDescriptor]) -> Result<()> {
        if descriptors.is_empty() {
            return Ok(());
        }
        let mut stmt = self.conn.prepare(
            "INSERT INTO series (id, target, metric, labels, unit)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
        )?;
        for descriptor in descriptors {
            let (target, labels) = self.scratch.row(descriptor.target(), descriptor.labels())?;
            stmt.execute(params![
                descriptor.id().0 as i64,
                target,
                descriptor.metric(),
                labels,
                unit_text(descriptor.unit())?,
            ])?;
        }
        self.scratch.release_burst();
        Ok(())
    }

    fn insert_points(&mut self, points: &[Point]) -> Result<()> {
        if points.is_empty() {
            return Ok(());
        }
        let mut appender = self.conn.appender("points")?;
        for point in points {
            // NaN/inf would poison every aggregate a future query computes: skip.
            if point.value.is_finite() {
                appender.append_row(params![
                    point.series.0 as i64,
                    point.ts.as_nanos(),
                    point.value
                ])?;
            }
        }
        appender.flush()?;
        Ok(())
    }

    fn insert_events(&mut self, events: &[Event]) -> Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        let mut appender = self.conn.appender("events")?;
        for event in events {
            let (target, data) = self.scratch.row(&event.target, &event.data)?;
            appender.append_row(params![
                event.ts.as_nanos(),
                target,
                event.kind.as_str(),
                data,
            ])?;
        }
        appender.flush()?;
        self.scratch.release_burst();
        Ok(())
    }

    fn index_artifact(&mut self, artifact: &ArtifactRow) -> Result<()> {
        self.conn.execute(
            "INSERT INTO artifacts
             (path, kind, target, ts_utc_ns, command_id, reason, size_bytes, objects, pause_ms)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
            params![
                artifact.path,
                artifact.kind,
                artifact.target.to_string(),
                artifact.ts.as_nanos(),
                artifact.command_id,
                artifact.reason,
                artifact.size_bytes as i64,
                artifact.objects as i64,
                artifact.pause_ms,
            ],
        )?;
        Ok(())
    }

    fn insert_snapshot_types(&mut self, rows: &[SnapshotTypeRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut stmt = self.conn.prepare(
            "INSERT OR REPLACE INTO snapshot_types
             (artifact, type_name, objects, shallow_bytes, retained_bytes)
             VALUES (?, ?, ?, ?, ?)",
        )?;
        for row in rows {
            stmt.execute(params![
                row.artifact,
                row.type_name,
                row.objects as i64,
                row.shallow_bytes as i64,
                row.retained_bytes.map(|bytes| bytes as i64),
            ])?;
        }
        Ok(())
    }
}

/// The `artifacts` table row as stored; the target id parses outside the row mapper so a
/// corrupt row fails the query with a contract error, not a duckdb conversion error.
pub(crate) type RawArtifactRow = (
    String,
    String,
    String,
    i64,
    Option<String>,
    String,
    i64,
    i64,
    f64,
);

pub(crate) fn raw_artifact_row(row: &duckdb::Row<'_>) -> duckdb::Result<RawArtifactRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
        row.get(7)?,
        row.get(8)?,
    ))
}

impl TryFrom<RawArtifactRow> for ArtifactRow {
    type Error = Error;

    fn try_from(
        (path, kind, target, ts, command_id, reason, size_bytes, objects, pause_ms): RawArtifactRow,
    ) -> Result<Self> {
        Ok(Self {
            path,
            kind,
            target: parse_target(&target)?,
            ts: Timestamp::from_nanos(ts),
            command_id,
            reason,
            size_bytes: size_bytes as u64,
            objects: objects as u64,
            pause_ms,
        })
    }
}

fn check_schema_version(conn: &Connection) -> Result<()> {
    let stored = conn.query_row(
        "SELECT value FROM wolf_meta WHERE key = 'schema_version'",
        [],
        |row| row.get::<_, String>(0),
    );
    match stored {
        Ok(text) => {
            let version: u32 = text.parse().map_err(|_| {
                Error::Contract(format!(
                    "wolf_meta.schema_version is not a number: {text:?}"
                ))
            })?;
            if version > SCHEMA_VERSION {
                return Err(Error::SchemaTooNew(version, SCHEMA_VERSION));
            }
            if version < SCHEMA_VERSION {
                // v1 → v3, v2 → v3: the `artifacts` and `snapshot_types` tables are
                // created by the DDL above (IF NOT EXISTS); nothing else changed.
                // Migrations that need data work get their own step here as versions
                // accumulate.
                conn.execute(
                    "UPDATE wolf_meta SET value = ? WHERE key = 'schema_version'",
                    params![SCHEMA_VERSION.to_string()],
                )?;
            }
            Ok(())
        }
        Err(duckdb::Error::QueryReturnedNoRows) => {
            conn.execute(
                "INSERT INTO wolf_meta (key, value) VALUES ('schema_version', ?)",
                params![SCHEMA_VERSION.to_string()],
            )?;
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}
