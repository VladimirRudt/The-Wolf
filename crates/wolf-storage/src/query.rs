//! Read-only view over the store file (`docs/architecture.md` §4.1): one in-memory
//! DuckDB connection that ATTACHes `storage.duckdb` read-only and answers queries over
//! it. This is the query surface future consumers use (CLI, MCP server, TUI) — they
//! never open the store file for writing.
//!
//! DuckDB file locks allow either one read-write connection or many read-only ones, so a
//! `QueryStore` and a running host cannot share the file. Use it after the host stops,
//! or against a copied snapshot of the store file.

use std::ops::Range;
use std::path::Path;

use duckdb::types::Value;
use duckdb::{Connection, params_from_iter};
use wolf_contract::{Event, Point, SeriesId, TargetId, Timestamp};

use crate::duckdb::{STORAGE_FILE, raw_artifact_row};
use crate::store::{ReadStore, parse_target};
use crate::{ArtifactRow, Result, SnapshotTypeRow, TargetInfo};

/// The catalog alias the store file is attached under.
const STORAGE: &str = "storage";

/// Read-only queries over the store file under a store root (the host's `--db` dir).
#[derive(Debug)]
pub struct QueryStore {
    conn: Connection,
    /// Whether the store file exists and is attached.
    attached: bool,
}

impl QueryStore {
    /// Attaches the store file under `root` read-only. A missing root or file gives an
    /// empty store, not an error.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch("SET preserve_insertion_order = false")?;
        let file = root.as_ref().join(STORAGE_FILE);
        let attached = file.exists();
        if attached {
            conn.execute_batch(&format!(
                "ATTACH '{}' AS {STORAGE} (READ_ONLY)",
                file.to_string_lossy().replace('\'', "''")
            ))?;
        }
        Ok(Self { conn, attached })
    }

    /// All registered targets, oldest first.
    pub fn targets(&self) -> Result<Vec<TargetInfo>> {
        let rows = self.query(
            &format!("SELECT id, first_seen_ns FROM {STORAGE}.targets ORDER BY first_seen_ns"),
            Vec::new(),
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )?;
        let mut targets = Vec::new();
        for (id, first_seen_ns) in rows {
            targets.push(TargetInfo {
                id: parse_target(&id)?,
                first_seen: Timestamp::from_nanos(first_seen_ns),
            });
        }
        Ok(targets)
    }

    /// Points of one series with `range.start <= ts < range.end`, time-ordered.
    pub fn points(&self, series: SeriesId, range: Range<Timestamp>) -> Result<Vec<Point>> {
        let rows = self.query(
            &format!(
                "SELECT ts_utc_ns, value FROM {STORAGE}.points
                 WHERE series_id = ? AND ts_utc_ns >= ? AND ts_utc_ns < ?
                 ORDER BY ts_utc_ns"
            ),
            vec![
                Value::from(series.0 as i64),
                Value::from(range.start.as_nanos()),
                Value::from(range.end.as_nanos()),
            ],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, f64>(1)?)),
        )?;
        Ok(rows
            .into_iter()
            .map(|(ts, value)| Point {
                series,
                ts: Timestamp::from_nanos(ts),
                value,
            })
            .collect())
    }

    /// Events of one target with `range.start <= ts < range.end`, time-ordered.
    pub fn events(&self, target: &TargetId, range: Range<Timestamp>) -> Result<Vec<Event>> {
        let rows = self.query(
            &format!(
                "SELECT ts_utc_ns, kind, data FROM {STORAGE}.events
                 WHERE target = ? AND ts_utc_ns >= ? AND ts_utc_ns < ?
                 ORDER BY ts_utc_ns"
            ),
            vec![
                Value::from(target.to_string()),
                Value::from(range.start.as_nanos()),
                Value::from(range.end.as_nanos()),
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
        for (ts, kind, data) in rows {
            events.push(Event {
                ts: Timestamp::from_nanos(ts),
                target: target.clone(),
                kind,
                data: serde_json::from_str(&data)?,
            });
        }
        Ok(events)
    }

    /// Every series the store knows, target then metric order. `labels` comes back as
    /// stored (JSON text); consumers that only display it need not parse it.
    pub fn series(&self) -> Result<Vec<crate::SeriesRow>> {
        let rows = self.query(
            &format!(
                "SELECT id, target, metric, labels, unit FROM {STORAGE}.series
                 ORDER BY target, metric"
            ),
            Vec::new(),
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )?;
        let mut out = Vec::new();
        for (id, target, metric, labels, unit) in rows {
            out.push(crate::SeriesRow {
                id: SeriesId(id as u64),
                target: parse_target(&target)?,
                metric,
                labels,
                unit,
            });
        }
        Ok(out)
    }

    /// The artifact index, newest first. A store file from before schema v2 has no
    /// `artifacts` table: empty, not an error.
    pub fn artifacts(&self) -> Result<Vec<ArtifactRow>> {
        if !self.has_table("artifacts")? {
            return Ok(Vec::new());
        }
        let rows = self.query(
            &format!(
                "SELECT path, kind, target, ts_utc_ns, command_id, reason, size_bytes, objects, pause_ms
                 FROM {STORAGE}.artifacts ORDER BY ts_utc_ns DESC"
            ),
            Vec::new(),
            raw_artifact_row,
        )?;
        let mut artifacts = Vec::new();
        for row in rows {
            artifacts.push(row.try_into()?);
        }
        Ok(artifacts)
    }

    /// One artifact's per-type aggregates (P2-5), name order. A store file from
    /// before schema v3 has no `snapshot_types` table: empty, not an error.
    pub fn snapshot_types(&self, artifact: &str) -> Result<Vec<SnapshotTypeRow>> {
        if !self.has_table("snapshot_types")? {
            return Ok(Vec::new());
        }
        let rows = self.query(
            &format!(
                "SELECT artifact, type_name, objects, shallow_bytes, retained_bytes
                 FROM {STORAGE}.snapshot_types WHERE artifact = ? ORDER BY type_name"
            ),
            vec![Value::from(artifact.to_owned())],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                ))
            },
        )?;
        Ok(rows
            .into_iter()
            .map(
                |(artifact, type_name, objects, shallow_bytes, retained_bytes)| SnapshotTypeRow {
                    artifact,
                    type_name,
                    objects: objects as u64,
                    shallow_bytes: shallow_bytes as u64,
                    retained_bytes: retained_bytes.map(|bytes| bytes as u64),
                },
            )
            .collect())
    }

    /// Whether the attached store has this table.
    fn has_table(&self, table: &str) -> Result<bool> {
        if !self.attached {
            return Ok(false);
        }
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM information_schema.tables
             WHERE table_catalog = 'storage' AND table_name = ?",
            params_from_iter([Value::from(table.to_owned())]),
            |row| row.get(0),
        )?;
        Ok(count > 0)
    }

    /// Runs `sql` and maps every row; an unattached store answers empty, not an error.
    fn query<T>(
        &self,
        sql: &str,
        bindings: Vec<Value>,
        map: impl FnMut(&duckdb::Row<'_>) -> duckdb::Result<T>,
    ) -> Result<Vec<T>> {
        if !self.attached {
            return Ok(Vec::new());
        }
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map(params_from_iter(bindings), map)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }
}

impl ReadStore for QueryStore {
    fn targets(&self) -> Result<Vec<TargetInfo>> {
        self.targets()
    }

    fn series(&self) -> Result<Vec<crate::SeriesRow>> {
        self.series()
    }

    fn points(&self, series: SeriesId, range: Range<Timestamp>) -> Result<Vec<Point>> {
        self.points(series, range)
    }

    fn events(&self, target: &TargetId, range: Range<Timestamp>) -> Result<Vec<Event>> {
        self.events(target, range)
    }

    fn artifacts(&self) -> Result<Vec<ArtifactRow>> {
        self.artifacts()
    }

    fn snapshot_types(&self, artifact: &str) -> Result<Vec<SnapshotTypeRow>> {
        self.snapshot_types(artifact)
    }
}
