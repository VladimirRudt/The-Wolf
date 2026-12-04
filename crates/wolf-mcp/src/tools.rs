//! The tool set (`docs/roadmap.md` Phase 4): read-only telemetry queries, snapshot
//! analysis over `.briefcase` files, and one guarded action (`take_snapshot`, §6.1
//! limits via the host's [`SnapshotManager`]). Outputs are plain text with a budget —
//! an MCP client reads them as prose, so keep them small and summarized (P4-4).
//!
//! The store is DuckDB single-writer: while a host runs on the same `--db`, opening it
//! read-only fails and the store-backed tools degrade to a clear error; the file tools
//! (snapshots, analysis) keep working.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde_json::{Value, json};
use wolf_briefcase::{Briefcase, Sidecar};
use wolf_contract::{Command, CommandId, CommandStatus, TargetId, Timestamp};
use wolf_dotnet::COMMAND_HEAP_SNAPSHOT;
use wolf_host::{SnapshotLimits, SnapshotManager, unknown_types_warning};
use wolf_storage::{QueryStore, SeriesRow};

/// Everything a tool call needs: the store (when it opens), the artifact directory,
/// and the snapshot machinery. Cheap to share by reference.
#[derive(Debug)]
pub struct Context {
    store: Option<QueryStore>,
    /// Why the store did not open (usually: a host holds the single-writer lock).
    store_error: Option<String>,
    /// Where `take_snapshot` writes and where relative snapshot paths resolve.
    artifacts_dir: PathBuf,
    snapshots: Mutex<SnapshotManager>,
    handle: tokio::runtime::Handle,
}

impl Context {
    /// Opens the store under `db_dir` read-only; failure degrades the store-backed
    /// tools to an error message instead of killing the server.
    pub fn open(db_dir: &Path, artifacts_dir: &Path, handle: tokio::runtime::Handle) -> Self {
        let (store, store_error) = match QueryStore::open(db_dir) {
            Ok(store) => (Some(store), None),
            Err(error) => (None, Some(error.to_string())),
        };
        Self {
            store,
            store_error,
            artifacts_dir: artifacts_dir.to_path_buf(),
            snapshots: Mutex::new(SnapshotManager::new(SnapshotLimits::default())),
            handle,
        }
    }

    fn store(&self) -> Result<&QueryStore, ToolError> {
        self.store.as_ref().ok_or_else(|| {
            ToolError::Execution(format!(
                "the telemetry store is not available: {}",
                self.store_error.as_deref().unwrap_or("not configured")
            ))
        })
    }
}

/// How a failed call is reported: `NotFound`/`Invalid` are JSON-RPC protocol errors,
/// `Execution` becomes an `isError` tool result (the model should see and read it).
#[derive(Debug)]
pub enum ToolError {
    NotFound(String),
    Invalid(String),
    Execution(String),
}

/// Tool result text is capped: rows beyond the budget are dropped with a hint to
/// narrow the query (P4-4).
const TEXT_BUDGET: usize = 4000;

/// Default look-back window for time-ranged tools, in minutes.
const DEFAULT_MINUTES: u64 = 60;

/// The `tools/list` answer. Read tools carry `readOnlyHint`; `take_snapshot` is the
/// one action and says so in its description.
pub fn definitions() -> Value {
    let target_prop = json!({
        "type": "string",
        "description": "Target id, e.g. pid:4812.1760843645@srv-a (see list_targets)",
    });
    let minutes_prop = json!({
        "type": "integer",
        "description": "Look-back window in minutes (default 60)",
    });
    let file_prop = json!({
        "type": "string",
        "description": ".briefcase file: absolute path, or a name under the server's artifact directory",
    });
    let limit_prop = json!({
        "type": "integer",
        "description": "Maximum rows returned (default 50, capped at 100)",
    });

    let read = |name: &str, description: &str, properties: Value, required: Vec<&str>| {
        json!({
            "name": name,
            "description": description,
            "inputSchema": {
                "type": "object",
                "properties": properties,
                "required": required,
            },
            "annotations": { "readOnlyHint": true },
        })
    };

    json!([
        read(
            "list_targets",
            "List observed processes (targets) with first-seen time.",
            json!({}),
            vec![],
        ),
        read(
            "list_markers",
            "Recent lifecycle events: attaches, snapshot starts/finishes/failures, session losses. \
             The least-token way to know what is going on.",
            json!({ "target": target_prop, "minutes_back": minutes_prop, "limit": limit_prop }),
            vec![],
        ),
        read(
            "get_series",
            "Time series of one metric for one target (min/max/last plus up to max_points \
             downsampled points). Metric names: docs/collector-dotnet.md §4, e.g. \
             dotnet.gc.heap.size, dotnet.heap.total, dotnet.alloc.rate, process.memory.rss.",
            json!({
                "target": target_prop,
                "metric": { "type": "string", "description": "Metric name, e.g. dotnet.gc.heap.size" },
                "generation": { "type": "string", "description": "Series label generation (gen0/gen1/gen2/loh/poh), for per-generation metrics" },
                "minutes_back": minutes_prop,
                "max_points": { "type": "integer", "description": "Maximum points returned (default 60)" },
            }),
            vec!["target", "metric"],
        ),
        read(
            "list_events",
            "Structured events of one target, newest first (GCs, gen0 summaries, snapshots).",
            json!({
                "target": target_prop,
                "minutes_back": minutes_prop,
                "kinds": { "type": "array", "items": { "type": "string" }, "description": "Event kinds to keep, e.g. [\"dotnet.gc\"]" },
                "limit": limit_prop,
            }),
            vec!["target"],
        ),
        read(
            "snapshot_summary",
            "One-line metadata of a snapshot file: objects, heap, capture cost, type-name quality.",
            json!({ "file": file_prop }),
            vec!["file"],
        ),
        read(
            "top_types",
            "Top types of a snapshot by shallow or retained size.",
            json!({
                "file": file_prop,
                "sort_by": { "type": "string", "enum": ["shallow", "retained"], "description": "default shallow; retained computes or reuses the analysis sidecar" },
                "top": { "type": "integer", "description": "Rows returned (default 20)" },
            }),
            vec!["file"],
        ),
        read(
            "top_dominators",
            "The individual objects with the largest retained subtrees (the dominator view).",
            json!({ "file": file_prop, "top": { "type": "integer", "description": "Rows returned (default 10)" } }),
            vec!["file"],
        ),
        read(
            "diff_snapshots",
            "Type growth between two snapshots (a → b): objects/shallow/retained deltas.",
            json!({
                "a": file_prop,
                "b": file_prop,
                "top": { "type": "integer", "description": "Rows returned (default 15)" },
            }),
            vec!["a", "b"],
        ),
        read(
            "path_to_root",
            "Why a type is alive: the shortest reference chain from a GC root to its largest object.",
            json!({
                "file": file_prop,
                "type": { "type": "string", "description": "Full type name, e.g. App.OrderView" },
            }),
            vec!["file", "type"],
        ),
        read(
            "situation",
            "Compact report on one target: heap, activity, process, recent GCs, latest snapshot. \
             Start here.",
            json!({ "target": target_prop, "minutes_back": minutes_prop }),
            vec!["target"],
        ),
        json!({
            "name": "take_snapshot",
            "description": "Capture a heap snapshot (.briefcase) of a running .NET process. \
                            Costs the target one full GC pause (~tens of ms); guardrails from \
                            docs/collector-dotnet.md §6.1 apply (min interval per target, \
                            concurrency, free disk).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pid": { "type": "integer", "description": "Process id of the target" },
                    "reason": { "type": "string", "description": "Recorded with the artifact (default \"mcp\")" },
                },
                "required": ["pid"],
            },
            "annotations": { "readOnlyHint": false, "destructiveHint": false },
        }),
    ])
}

/// Executes one tool. Never panics on arguments: bad input is `Invalid`, runtime
/// trouble is `Execution`.
pub fn call(ctx: &Context, name: &str, args: &Value) -> Result<String, ToolError> {
    match name {
        "list_targets" => list_targets(ctx),
        "list_markers" => list_markers(ctx, args),
        "get_series" => get_series(ctx, args),
        "list_events" => list_events(ctx, args),
        "snapshot_summary" => snapshot_summary(ctx, args),
        "top_types" => top_types(ctx, args),
        "top_dominators" => top_dominators(ctx, args),
        "diff_snapshots" => diff_snapshots(ctx, args),
        "path_to_root" => path_to_root(ctx, args),
        "situation" => situation(ctx, args),
        "take_snapshot" => take_snapshot(ctx, args),
        other => Err(ToolError::NotFound(other.to_owned())),
    }
}

// ---- Read tools over the telemetry store ----

fn list_targets(ctx: &Context) -> Result<String, ToolError> {
    let targets = ctx.store()?.targets().map_err(execution)?;
    if targets.is_empty() {
        return Ok("no targets recorded".to_owned());
    }
    let mut lines = vec!["TARGET  FIRST SEEN (UTC)".to_owned()];
    for info in &targets {
        lines.push(format!("{}  {}", info.id, clock(&info.first_seen)));
    }
    Ok(budget(lines))
}

/// Kinds worth a timeline marker, in storage order.
const MARKER_KINDS: &[&str] = &[
    "target.attached",
    "target.detached",
    "session.started",
    "session.lost",
    "dotnet.snapshot.started",
    "dotnet.snapshot.finished",
    "dotnet.snapshot.failed",
];

fn list_markers(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let store = ctx.store()?;
    let range = window(args)?;
    let limit = limit(args, 50);
    let targets = match optional_str(args, "target") {
        Some(target) => vec![parse_target(target)?],
        None => store
            .targets()
            .map_err(execution)?
            .into_iter()
            .map(|info| info.id)
            .collect(),
    };
    let mut lines = Vec::new();
    for target in &targets {
        let events = store.events(target, range.clone()).map_err(execution)?;
        for event in events.iter().rev() {
            if !MARKER_KINDS.contains(&event.kind.as_str()) {
                continue;
            }
            let detail = serde_json::to_string(&event.data).unwrap_or_default();
            lines.push(format!(
                "{}  {:<24} {}  {}",
                clock(&event.ts),
                event.kind,
                target,
                detail
            ));
            if lines.len() >= limit {
                break;
            }
        }
    }
    if lines.is_empty() {
        return Ok("no markers in range".to_owned());
    }
    Ok(budget(lines))
}

fn get_series(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let store = ctx.store()?;
    let target = parse_target(required(args, "target")?)?;
    let metric = required(args, "metric")?;
    let generation = optional_str(args, "generation");
    let max_points = get_u64(args, "max_points", 60).clamp(1, 500) as usize;
    let range = window(args)?;

    let row = store
        .series()
        .map_err(execution)?
        .into_iter()
        .find(|row| {
            row.target == target
                && row.metric == metric
                && generation.is_none_or(|g| generation_of(row).as_deref() == Some(g))
        })
        .ok_or_else(|| {
            ToolError::Execution(format!(
                "no series {metric:?} for {target}{}",
                generation.map_or(String::new(), |g| format!(" (generation {g})"))
            ))
        })?;
    let points = store.points(row.id, range).map_err(execution)?;
    if points.is_empty() {
        return Ok(format!("no points for {metric:?} in range"));
    }

    let mut lines = vec![format!(
        "{metric} for {target} ({}, {} points in range)",
        row.unit,
        points.len()
    )];
    let min = points.iter().map(|p| p.value).fold(f64::MAX, f64::min);
    let max = points.iter().map(|p| p.value).fold(f64::MIN, f64::max);
    let last = points.last().expect("non-empty").value;
    lines.push(format!("min {:.2}  max {:.2}  last {:.2}", min, max, last));
    for point in downsample(&points, max_points) {
        lines.push(format!("{}  {:.2}", clock(&point.ts), point.value));
    }
    Ok(budget(lines))
}

fn list_events(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let store = ctx.store()?;
    let target = parse_target(required(args, "target")?)?;
    let range = window(args)?;
    let limit = limit(args, 50);
    let kinds: Vec<&str> = args
        .get("kinds")
        .and_then(Value::as_array)
        .map(|kinds| kinds.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();

    let mut events = store.events(&target, range).map_err(execution)?;
    events.reverse();
    let mut lines = Vec::new();
    for event in &events {
        if !kinds.is_empty() && !kinds.contains(&event.kind.as_str()) {
            continue;
        }
        let detail = serde_json::to_string(&event.data).unwrap_or_default();
        lines.push(format!(
            "{}  {:<24} {}",
            clock(&event.ts),
            event.kind,
            detail
        ));
        if lines.len() >= limit {
            break;
        }
    }
    if lines.is_empty() {
        return Ok("no events in range".to_owned());
    }
    Ok(budget(lines))
}

// ---- Snapshot file tools ----

fn snapshot_summary(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let file = resolve_file(ctx, required(args, "file")?)?;
    let briefcase = open_briefcase(&file)?;
    let metadata = metadata(&briefcase);
    let heap: u64 = (0..briefcase.object_count())
        .map(|i| briefcase.size_of(i))
        .sum();
    let mut lines = vec![
        format!(
            "{}: {} objects, {} edges, {} types, heap {}",
            file.display(),
            briefcase.object_count(),
            briefcase.edge_targets().len(),
            briefcase.type_count(),
            human_bytes(heap),
        ),
        format!(
            "target {} on {}, captured {}, dump GC #{}, pause {:.1} ms, reason {:?}",
            metadata["target_id"].as_str().unwrap_or("?"),
            metadata["host"].as_str().unwrap_or("?"),
            metadata["captured_ns"],
            metadata["gc_number"],
            metadata["pause_ms"].as_f64().unwrap_or(0.0),
            metadata["reason"].as_str().unwrap_or("?"),
        ),
    ];
    let unknown = metadata["unknown_type_objects"].as_u64().unwrap_or(0);
    if unknown > 0 {
        lines.push(format!(
            "warning: {unknown} objects have unknown types (!unknown:<methodtable>); another \
             tracing session likely held the runtime's Type keyword during the capture — \
             docs/collector-dotnet.md §6.2"
        ));
    }
    Ok(budget(lines))
}

fn top_types(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let file = resolve_file(ctx, required(args, "file")?)?;
    let top = get_u64(args, "top", 20).clamp(1, 100) as usize;
    let by_retained = optional_str(args, "sort_by") == Some("retained");
    let briefcase = open_briefcase(&file)?;
    let retained = if by_retained {
        Some(retained_column(&file, &briefcase)?)
    } else {
        None
    };
    let mut stats = wolf_analysis::type_stats(&briefcase, retained.as_deref());
    if by_retained {
        stats.sort_by_key(|row| std::cmp::Reverse(row.retained_bytes.unwrap_or(0)));
    } else {
        stats.sort_by_key(|row| std::cmp::Reverse(row.shallow_bytes));
    }
    let mut lines = vec![format!(
        "top {} types of {} by {} size",
        top,
        file.display(),
        if by_retained { "retained" } else { "shallow" },
    )];
    for row in stats.iter().take(top) {
        lines.push(format!(
            "{:>10} {:>12} {:>12}  {}",
            row.objects,
            human_bytes(row.shallow_bytes),
            row.retained_bytes.map_or("-".to_owned(), human_bytes),
            row.name,
        ));
    }
    Ok(budget(lines))
}

fn top_dominators(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let file = resolve_file(ctx, required(args, "file")?)?;
    let top = get_u64(args, "top", 10).clamp(1, 100) as usize;
    let briefcase = open_briefcase(&file)?;
    let retained = retained_column(&file, &briefcase)?;
    let mut dominators: Vec<(usize, u64)> = retained.iter().copied().enumerate().collect();
    dominators.sort_by_key(|&(_, bytes)| std::cmp::Reverse(bytes));
    let mut lines = vec![format!("top {top} dominators of {}", file.display())];
    for &(object, retained) in dominators.iter().take(top) {
        lines.push(format!(
            "{:#x}  {:>12} {:>12}  {}",
            briefcase.obj_address()[object],
            human_bytes(briefcase.size_of(object)),
            human_bytes(retained),
            briefcase.type_name(briefcase.obj_type()[object]),
        ));
    }
    Ok(budget(lines))
}

fn diff_snapshots(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let file_a = resolve_file(ctx, required(args, "a")?)?;
    let file_b = resolve_file(ctx, required(args, "b")?)?;
    let top = get_u64(args, "top", 15).clamp(1, 100) as usize;
    let a = open_briefcase(&file_a)?;
    let b = open_briefcase(&file_b)?;
    let retained_a = open_sidecar(&file_a).map(|s| s.retained().to_vec());
    let retained_b = open_sidecar(&file_b).map(|s| s.retained().to_vec());
    let both_retained = retained_a.is_some() && retained_b.is_some();
    let mut rows = wolf_analysis::diff(&a, &b, retained_a.as_deref(), retained_b.as_deref());
    rows.retain(|row| {
        row.objects_delta() > 0
            || row.shallow_delta() > 0
            || row.retained_delta().is_some_and(|delta| delta > 0)
    });
    if both_retained {
        rows.sort_by_key(|row| {
            std::cmp::Reverse((
                row.retained_delta().expect("both sides analyzed"),
                row.objects_delta(),
            ))
        });
    } else {
        rows.sort_by_key(|row| std::cmp::Reverse((row.shallow_delta(), row.objects_delta())));
    }

    let heap = |briefcase: &Briefcase| {
        (0..briefcase.object_count())
            .map(|i| briefcase.size_of(i))
            .sum::<u64>()
    };
    let (heap_a, heap_b) = (heap(&a), heap(&b));
    let mut lines = vec![
        format!("diff {} → {}", file_a.display(), file_b.display()),
        format!(
            "heap {} → {} ({:+})",
            human_bytes(heap_a),
            human_bytes(heap_b),
            human_delta(heap_b as i64 - heap_a as i64),
        ),
    ];
    if rows.is_empty() {
        lines.push("(no type grew)".to_owned());
    }
    for row in rows.iter().take(top) {
        lines.push(format!(
            "{:>+12} {:>12} {:>12}  {}",
            row.objects_delta(),
            human_delta(row.shallow_delta()),
            row.retained_delta().map_or("-".to_owned(), human_delta),
            row.name,
        ));
    }
    if !both_retained {
        lines.push(
            "note: retained deltas need analysis sidecars on both files (top_types with \
             sort_by=retained computes them)"
                .to_owned(),
        );
    }
    Ok(budget(lines))
}

fn path_to_root(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let file = resolve_file(ctx, required(args, "file")?)?;
    let type_name = required(args, "type")?;
    let briefcase = open_briefcase(&file)?;
    let sidecar_path = wolf_analysis::sidecar_path(&file);
    let sidecar = match open_sidecar(&file) {
        Some(sidecar) => sidecar,
        // Convenience over the CLI: analyze on demand instead of failing.
        None => {
            wolf_analysis::write_analysis(&briefcase, &sidecar_path)
                .map_err(|error| execution(format!("analyze {}: {error}", file.display())))?;
            open_sidecar(&file).ok_or_else(|| execution("sidecar missing after analyze"))?
        }
    };
    let Some(path) = wolf_analysis::path_to_root(&briefcase, &sidecar, type_name) else {
        return Err(execution(format!(
            "no path: type {type_name:?} not found, or unreachable in the snapshot"
        )));
    };
    let root = path.root_kind.map(root_kind_name).unwrap_or("unknown root");
    let mut lines = vec![format!("why {type_name} is alive:")];
    for (i, step) in path.steps.iter().enumerate() {
        let prefix = if i == 0 {
            format!("  {root} → ")
        } else {
            format!("  {}→ ", "  ".repeat(i))
        };
        lines.push(format!(
            "{prefix}{} @ {:#x} ({} shallow)",
            step.type_name,
            step.address,
            human_bytes(step.shallow_bytes),
        ));
    }
    Ok(budget(lines))
}

// ---- Situation (P3-1) ----

/// `situation` gathers the facts (the host's shared gather) and formats them with the
/// shared `wolf_analysis::situation` builder (P3-1).
fn situation(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let target = parse_target(required(args, "target")?)?;
    let minutes = get_u64(args, "minutes_back", DEFAULT_MINUTES);
    let input = wolf_host::gather_situation(
        ctx.store()?,
        &target,
        std::time::Duration::from_secs(minutes * 60),
    )
    .map_err(execution)?;
    Ok(budget(wolf_analysis::situation(&input)))
}

// ---- The one action ----

fn take_snapshot(ctx: &Context, args: &Value) -> Result<String, ToolError> {
    let pid = get_u64(args, "pid", u64::MAX);
    if pid == u64::MAX || pid > u32::MAX as u64 {
        return Err(ToolError::Invalid("missing or invalid \"pid\"".to_owned()));
    }
    let pid = pid as u32;
    let reason = optional_str(args, "reason").unwrap_or("mcp").to_owned();
    let target = wolf_host::target_id(pid)
        .map_err(|error| execution(format!("cannot identify pid {pid}: {error}")))?;
    let command = Command {
        command_id: CommandId(format!("mcp-{}", Timestamp::now().as_nanos())),
        target,
        name: COMMAND_HEAP_SNAPSHOT.to_owned(),
        reason,
        params: Default::default(),
    };
    let report = ctx
        .snapshots
        .lock()
        .map_err(|_| execution("snapshot manager poisoned"))?
        .execute(&command, pid, &ctx.artifacts_dir, &ctx.handle);
    match report.result.status {
        CommandStatus::Done => {
            let artifact = report
                .result
                .artifact
                .as_ref()
                .map(|a| a.path.clone())
                .unwrap_or_else(|| "?".to_owned());
            let finished = report.events.last().expect("finished event");
            let mut lines = vec![format!(
                "snapshot {}: {} objects, {:.1} MB heap, pause {:.1} ms (under {})",
                artifact,
                finished.data["objects"],
                finished.data["size_mb"].as_f64().unwrap_or(0.0),
                finished.data["pause_ms"].as_f64().unwrap_or(0.0),
                ctx.artifacts_dir.display(),
            )];
            if let Some(warning) = unknown_types_warning(&report) {
                lines.push(format!("warning: {warning}"));
            }
            Ok(budget(lines))
        }
        status => Err(execution(format!(
            "snapshot {status:?}: {}",
            report
                .result
                .message
                .unwrap_or_else(|| "no message".to_owned())
        ))),
    }
}

// ---- Helpers ----

fn resolve_file(ctx: &Context, file: &str) -> Result<PathBuf, ToolError> {
    let path = PathBuf::from(file);
    if path.is_absolute() || path.exists() {
        return Ok(path);
    }
    Ok(ctx.artifacts_dir.join(path))
}

fn open_briefcase(file: &Path) -> Result<Briefcase, ToolError> {
    Briefcase::open(file).map_err(|error| execution(format!("{}: {error}", file.display())))
}

fn open_sidecar(file: &Path) -> Option<Sidecar> {
    Sidecar::open(&wolf_analysis::sidecar_path(file)).ok()
}

/// Retained sizes of one briefcase, from the sidecar or a fresh analysis (which also
/// writes the sidecar for the next caller).
fn retained_column(file: &Path, briefcase: &Briefcase) -> Result<Vec<u64>, ToolError> {
    if let Some(sidecar) = open_sidecar(file) {
        return Ok(sidecar.retained().to_vec());
    }
    let analysis = wolf_analysis::analyze(briefcase);
    let retained = analysis.retained.clone();
    let _ = wolf_analysis::write_analysis(briefcase, &wolf_analysis::sidecar_path(file));
    Ok(retained)
}

fn metadata(briefcase: &Briefcase) -> Value {
    serde_json::from_str(briefcase.metadata()).unwrap_or_else(|_| json!({}))
}

fn required<'a>(args: &'a Value, name: &str) -> Result<&'a str, ToolError> {
    args.get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| ToolError::Invalid(format!("missing required argument \"{name}\"")))
}

fn optional_str<'a>(args: &'a Value, name: &str) -> Option<&'a str> {
    args.get(name).and_then(Value::as_str)
}

fn get_u64(args: &Value, name: &str, default: u64) -> u64 {
    args.get(name).and_then(Value::as_u64).unwrap_or(default)
}

fn limit(args: &Value, default: u64) -> usize {
    get_u64(args, "limit", default).clamp(1, 100) as usize
}

fn window(args: &Value) -> Result<std::ops::Range<Timestamp>, ToolError> {
    let minutes = get_u64(args, "minutes_back", DEFAULT_MINUTES);
    let now = Timestamp::now();
    Ok(Timestamp::from_nanos(now.as_nanos() - (minutes as i64) * 60 * 1_000_000_000)..now)
}

fn parse_target(text: &str) -> Result<TargetId, ToolError> {
    text.parse()
        .map_err(|error| ToolError::Invalid(format!("bad target {text:?}: {error}")))
}

/// The `generation` label of a series row (labels arrive as stored JSON text).
fn generation_of(row: &SeriesRow) -> Option<String> {
    serde_json::from_str::<Value>(&row.labels).ok()?["generation"]
        .as_str()
        .map(str::to_owned)
}

/// Equal-count buckets, averaged. Small inputs pass through unchanged.
fn downsample(points: &[wolf_contract::Point], max: usize) -> Vec<wolf_contract::Point> {
    if points.len() <= max {
        return points.to_vec();
    }
    let bucket = points.len().div_ceil(max);
    points
        .chunks(bucket)
        .map(|chunk| {
            let sum: f64 = chunk.iter().map(|p| p.value).sum();
            wolf_contract::Point {
                ts: chunk[chunk.len() / 2].ts,
                value: sum / chunk.len() as f64,
                series: chunk[0].series,
            }
        })
        .collect()
}

/// Truncates long row lists at the text budget (P4-4), with a pointer to narrow.
fn budget(lines: Vec<String>) -> String {
    let total = lines.len();
    let mut out = String::new();
    for (kept, line) in lines.into_iter().enumerate() {
        if out.len() + line.len() + 1 > TEXT_BUDGET && kept > 0 {
            let _ = write!(
                out,
                "… {} more rows truncated (narrow the query or raise the limit)",
                total - kept
            );
            return out;
        }
        let _ = writeln!(out, "{line}");
    }
    out.trim_end().to_owned()
}

/// UTC wall clock of a timestamp, `HH:MM:SS`.
fn clock(ts: &Timestamp) -> String {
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

fn human_delta(delta: i64) -> String {
    let sign = if delta < 0 { "-" } else { "+" };
    format!("{sign}{}", human_bytes(delta.unsigned_abs()))
}

fn root_kind_name(kind: u8) -> &'static str {
    match kind {
        wolf_briefcase::ROOT_STACK => "stack root",
        wolf_briefcase::ROOT_HANDLE => "handle root",
        wolf_briefcase::ROOT_FINALIZER => "finalizer root",
        wolf_briefcase::ROOT_STATIC => "static root",
        _ => "root",
    }
}

fn execution(message: impl std::fmt::Display) -> ToolError {
    ToolError::Execution(message.to_string())
}
