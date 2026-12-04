//! Gathering the facts for a situation report (P3-1): reads the store's series, events
//! and artifact index for one target and fills the [`SituationInput`] that
//! `wolf_analysis::situation` formats. Shared by the CLI (`mrwolf situation`), the MCP
//! `situation` tool and the watch view's `situation` command (answered by the writer
//! through [`ReadStore`], the only safe read path while the host runs); the report
//! builder itself lives in `wolf-analysis`.

use std::time::Duration;

use wolf_analysis::{
    ActivityFact, GcFact, HeapFact, ProcessFact, SituationInput, SnapshotFact, TypeFact,
};
use wolf_contract::{TargetId, Timestamp};
use wolf_storage::{ReadStore, SeriesRow};

/// Fills a [`SituationInput`] for `target` from the store, looking `window` back.
/// Missing facts stay `None` — the report renders them as dashes.
pub fn gather_situation(
    store: &impl ReadStore,
    target: &TargetId,
    window: Duration,
) -> Result<SituationInput, String> {
    let now = Timestamp::now();
    let range = Timestamp::from_nanos(
        now.as_nanos() - i64::try_from(window.as_nanos()).unwrap_or(i64::MAX),
    )..now;
    let series = store.series().map_err(|e| e.to_string())?;

    // The newest point of a metric in the window, across its label variants.
    let latest = |metric: &str, generation: Option<&str>| -> Result<Option<f64>, String> {
        let mut value = None;
        for row in series.iter().filter(|row| {
            row.target == *target
                && row.metric == metric
                && generation_of(row).as_deref() == generation
        }) {
            if let Some(point) = store
                .points(row.id, range.clone())
                .map_err(|e| e.to_string())?
                .last()
            {
                value = Some(point.value);
            }
        }
        Ok(value)
    };

    let mut generations = Vec::new();
    for g in ["gen0", "gen1", "gen2", "loh", "poh"] {
        if let Some(value) = latest("dotnet.gc.heap.size", Some(g))? {
            generations.push((g.to_owned(), value));
        }
    }

    let events = store
        .events(target, range.clone())
        .map_err(|e| e.to_string())?;
    let recent_gcs = events
        .iter()
        .rev()
        .filter(|event| event.kind == wolf_dotnet::GC_EVENT)
        .take(5)
        .map(|event| GcFact {
            clock: clock(&event.ts),
            generation: event.data["generation"].as_u64().unwrap_or(0),
            kind: text(&event.data["type"]),
            reason: text(&event.data["reason"]),
            pause_ms: event.data["pause_ms"].as_f64().unwrap_or(0.0),
        })
        .collect();
    let gen0 = events
        .iter()
        .rev()
        .find(|event| event.kind == wolf_dotnet::GEN0_SUMMARY_EVENT)
        .map(|event| {
            (
                event.data["count"].as_u64().unwrap_or(0),
                event.data["total_pause_ms"].as_f64().unwrap_or(0.0),
            )
        });

    let snapshot = store
        .artifacts()
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|row| row.target == *target)
        .map(|row| SnapshotFact {
            file: row.path,
            captured: clock(&row.ts),
            objects: row.objects,
            file_bytes: row.size_bytes,
        });
    let mut top_types = match &snapshot {
        Some(snapshot) => store
            .snapshot_types(&snapshot.file)
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|row| TypeFact {
                name: row.type_name,
                objects: row.objects,
                shallow_bytes: row.shallow_bytes,
            })
            .collect::<Vec<_>>(),
        None => Vec::new(),
    };
    top_types.sort_by_key(|row| std::cmp::Reverse(row.shallow_bytes));
    top_types.truncate(5);

    let mut notes = Vec::new();
    for row in series
        .iter()
        .filter(|row| row.target == *target && row.metric == "dotnet.heap.total")
    {
        let points = store
            .points(row.id, range.clone())
            .map_err(|e| e.to_string())?;
        if let (Some(first), Some(last)) = (points.first(), points.last()) {
            let delta = last.value - first.value;
            if delta.abs() > 1e6 {
                notes.push(format!(
                    "heap total {} {} over the last {} min",
                    if delta < 0.0 { "shrank" } else { "grew" },
                    human_bytes(delta.abs() as u64),
                    window.as_secs() / 60,
                ));
            }
        }
    }

    Ok(SituationInput {
        target: target.to_string(),
        as_of: clock(&now),
        heap: HeapFact {
            total: latest("dotnet.heap.total", None)?,
            generations,
            committed: latest("dotnet.gc.committed", None)?,
            fragmentation: latest("dotnet.gc.fragmentation", None)?,
        },
        activity: ActivityFact {
            alloc_rate: latest("dotnet.alloc.rate", None)?,
            time_in_gc: latest("dotnet.gc.time_in_gc", None)?,
            gen0,
        },
        process: ProcessFact {
            rss: latest("process.memory.rss", None)?,
            private: latest("process.memory.private", None)?,
            threads: latest("process.threads", None)?,
        },
        recent_gcs,
        snapshot,
        top_types,
        notes,
    })
}

/// The `generation` label of a series row (labels arrive as stored JSON text).
fn generation_of(row: &SeriesRow) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(&row.labels).ok()?["generation"]
        .as_str()
        .map(str::to_owned)
}

/// Event detail values are strings when named, raw numbers otherwise.
fn text(value: &serde_json::Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

/// UTC wall clock of a timestamp, `HH:MM:SS`.
pub fn clock(ts: &Timestamp) -> String {
    let secs = ts.as_nanos().div_euclid(1_000_000_000).rem_euclid(86_400);
    format!("{:02}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60)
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
