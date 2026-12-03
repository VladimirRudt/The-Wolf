//! The situation report (`docs/roadmap.md` P3-1): a compact, readable summary of one
//! target from telemetry facts and its latest snapshot. Pure formatting over caller-
//! gathered facts — the store read is the caller's job, so the same builder serves the
//! CLI (`mrwolf situation`) and the MCP `situation` tool.

use std::fmt::Write as _;

/// Latest heap numbers (counters + GCHeapStats).
#[derive(Debug, Clone, Default)]
pub struct HeapFact {
    pub total: Option<f64>,
    /// (generation, bytes) in display order: gen0, gen1, gen2, loh, poh.
    pub generations: Vec<(String, f64)>,
    pub committed: Option<f64>,
    pub fragmentation: Option<f64>,
}

/// Latest activity numbers (counters + gen0 summary).
#[derive(Debug, Clone, Default)]
pub struct ActivityFact {
    pub alloc_rate: Option<f64>,
    pub time_in_gc: Option<f64>,
    /// Last gen0 summary: GCs per second and their total pause.
    pub gen0: Option<(u64, f64)>,
}

/// Latest process numbers.
#[derive(Debug, Clone, Default)]
pub struct ProcessFact {
    pub rss: Option<f64>,
    pub private: Option<f64>,
    pub threads: Option<f64>,
}

/// One recent GC, preformatted for the log.
#[derive(Debug, Clone)]
pub struct GcFact {
    pub clock: String,
    pub generation: u64,
    pub kind: String,
    pub reason: String,
    pub pause_ms: f64,
}

/// The target's latest snapshot artifact.
#[derive(Debug, Clone)]
pub struct SnapshotFact {
    pub file: String,
    pub captured: String,
    pub objects: u64,
    /// The artifact file's size (the heap bytes are not indexed).
    pub file_bytes: u64,
}

/// One type's aggregate from the latest snapshot's stats table.
#[derive(Debug, Clone)]
pub struct TypeFact {
    pub name: String,
    pub objects: u64,
    pub shallow_bytes: u64,
}

/// Everything the report needs; the caller gathers it from the store.
#[derive(Debug, Clone)]
pub struct SituationInput {
    pub target: String,
    /// Report timestamp, `HH:MM:SS` UTC.
    pub as_of: String,
    pub heap: HeapFact,
    pub activity: ActivityFact,
    pub process: ProcessFact,
    pub recent_gcs: Vec<GcFact>,
    pub snapshot: Option<SnapshotFact>,
    /// Top types of the latest snapshot by shallow size.
    pub top_types: Vec<TypeFact>,
    /// Factual observations the caller computed (e.g. heap growth over the window).
    pub notes: Vec<String>,
}

/// The situation report as display lines.
pub fn situation(input: &SituationInput) -> Vec<String> {
    let mut lines = vec![format!(
        "situation of {} (as of {})",
        input.target, input.as_of
    )];

    let mut heap = format!("heap      total {}", human(input.heap.total));
    for (generation, value) in &input.heap.generations {
        write!(heap, "  {generation} {}", human_bytes(*value as u64)).expect("string");
    }
    write!(heap, "  committed {}", human(input.heap.committed)).expect("string");
    write!(
        heap,
        "  fragmentation {}",
        percent(input.heap.fragmentation)
    )
    .expect("string");
    lines.push(heap);

    let mut activity = format!(
        "activity  alloc rate {}  time in GC {}",
        rate(input.activity.alloc_rate),
        percent(input.activity.time_in_gc)
    );
    if let Some((count, pause_ms)) = input.activity.gen0 {
        write!(activity, "  gen0 ×{count}/s pause {pause_ms:.1} ms").expect("string");
    }
    lines.push(activity);

    lines.push(format!(
        "process   rss {}  private {}  threads {}",
        human(input.process.rss),
        human(input.process.private),
        count(input.process.threads),
    ));

    lines.push("recent GCs:".to_owned());
    if input.recent_gcs.is_empty() {
        lines.push("  (none in range)".to_owned());
    }
    for gc in &input.recent_gcs {
        lines.push(format!(
            "  {}  gen{} {} {}  pause {:.1} ms",
            gc.clock, gc.generation, gc.kind, gc.reason, gc.pause_ms
        ));
    }

    match &input.snapshot {
        Some(snapshot) => lines.push(format!(
            "latest snapshot: {} (captured {}), {} objects, file {}",
            snapshot.file,
            snapshot.captured,
            snapshot.objects,
            human_bytes(snapshot.file_bytes),
        )),
        None => lines.push("latest snapshot: none recorded".to_owned()),
    }
    if !input.top_types.is_empty() {
        lines.push("  top types by shallow:".to_owned());
        for fact in &input.top_types {
            lines.push(format!(
                "    {:>10} {:>12}  {}",
                fact.objects,
                human_bytes(fact.shallow_bytes),
                fact.name,
            ));
        }
    }
    for note in &input.notes {
        lines.push(format!("note: {note}"));
    }
    lines
}

fn human(value: Option<f64>) -> String {
    value.map_or("—".to_owned(), |v| human_bytes(v as u64))
}

fn percent(value: Option<f64>) -> String {
    value.map_or("—".to_owned(), |v| format!("{v:.0} %"))
}

fn rate(value: Option<f64>) -> String {
    value.map_or("—".to_owned(), |v| format!("{:.1} MB/s", v / 1e6))
}

fn count(value: Option<f64>) -> String {
    value.map_or("—".to_owned(), |v| format!("{v:.0}"))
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
    fn report_covers_heap_activity_process_gcs_and_snapshot() {
        let input = SituationInput {
            target: "pid:42.1@host".to_owned(),
            as_of: "12:00:00".to_owned(),
            heap: HeapFact {
                total: Some(120.0 * (1 << 20) as f64),
                generations: vec![
                    ("gen0".to_owned(), 1.0),
                    ("gen2".to_owned(), 90.0 * (1 << 20) as f64),
                ],
                committed: Some(150.0 * (1 << 20) as f64),
                fragmentation: Some(7.0),
            },
            activity: ActivityFact {
                alloc_rate: Some(50.0 * 1e6),
                time_in_gc: Some(3.0),
                gen0: Some((42, 31.0)),
            },
            process: ProcessFact {
                rss: Some(300.0 * (1 << 20) as f64),
                private: None,
                threads: Some(25.0),
            },
            recent_gcs: vec![GcFact {
                clock: "11:59:59".to_owned(),
                generation: 2,
                kind: "blocking".to_owned(),
                reason: "AllocLarge".to_owned(),
                pause_ms: 12.5,
            }],
            snapshot: Some(SnapshotFact {
                file: "h_42_x.briefcase".to_owned(),
                captured: "11:30:00".to_owned(),
                objects: 1_000_000,
                file_bytes: 40_000_000,
            }),
            top_types: vec![TypeFact {
                name: "App.OrderView".to_owned(),
                objects: 500_000,
                shallow_bytes: 20_000_000,
            }],
            notes: vec!["heap total grew +12.0 MB over the last 60 min".to_owned()],
        };
        let lines = situation(&input);
        assert!(lines[0].contains("pid:42.1@host"));
        assert!(lines.iter().any(|l| l.contains("gen2 90.0 MB")));
        assert!(lines.iter().any(|l| l.contains("gen0 ×42/s")));
        assert!(lines.iter().any(|l| l.contains("gen2 blocking AllocLarge")));
        assert!(lines.iter().any(|l| l.contains("h_42_x.briefcase")));
        assert!(lines.iter().any(|l| l.contains("App.OrderView")));
        assert!(lines.iter().any(|l| l.contains("heap total grew +12.0 MB")));
    }

    #[test]
    fn missing_facts_render_dashes() {
        let input = SituationInput {
            target: "pid:1.1@h".to_owned(),
            as_of: "00:00:00".to_owned(),
            heap: HeapFact::default(),
            activity: ActivityFact::default(),
            process: ProcessFact::default(),
            recent_gcs: Vec::new(),
            snapshot: None,
            top_types: Vec::new(),
            notes: Vec::new(),
        };
        let lines = situation(&input);
        assert!(lines[1].contains("—"));
        assert!(lines.iter().any(|l| l == "  (none in range)"));
        assert!(lines.iter().any(|l| l == "latest snapshot: none recorded"));
    }
}
