//! Analysis commands (P2-9): `analyze` computes dominators, retained sizes and BFS
//! parents into the `.analysis` sidecar (and records per-type stats with `--db`);
//! `open` shows a snapshot's summary, top types and top dominators; `diff` shows type
//! growth between two snapshots; `path` shows why a type is alive. Thin presentation
//! over `wolf-analysis` — heavy lifting and file formats live in the libraries.

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Instant;

use wolf_analysis::TypeStats;
use wolf_briefcase::{Briefcase, Sidecar};
use wolf_contract::TargetId;
use wolf_dotnet::ARTIFACT_KIND_BRIEFCASE;
use wolf_storage::{ArtifactRow, STORAGE_FILE, SnapshotTypeRow, Storage, Store};

/// The shared shape of the subcommand iterators (`std::env::args` minus the exe).
pub type Args = std::iter::Peekable<std::iter::Skip<std::env::Args>>;

const NO_SIDECAR: &str = "no analysis sidecar; run `mrwolf analyze <file>` first";

/// `mrwolf analyze [--db <dir>] <file.briefcase>` (P2-6/P2-7): compute the analysis
/// and write the `.analysis` sidecar next to the snapshot. With `--db`, also index
/// the artifact and record its per-type stats (P2-5).
pub fn analyze(mut args: Args) -> ExitCode {
    let mut db_dir: Option<PathBuf> = None;
    let mut file = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--db" => {
                let Some(path) = args.next() else {
                    return usage("analyze [--db <dir>] <file.briefcase>");
                };
                db_dir = Some(PathBuf::from(path));
            }
            _ => file = Some(PathBuf::from(arg)),
        }
    }
    let Some(file) = file else {
        return usage("analyze [--db <dir>] <file.briefcase>");
    };
    let Some(briefcase) = open_briefcase(&file) else {
        return ExitCode::FAILURE;
    };
    let sidecar_path = wolf_analysis::sidecar_path(&file);
    let started = Instant::now();
    let bytes = match wolf_analysis::write_analysis(&briefcase, &sidecar_path) {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("mrwolf: analyze {}: {error}", file.display());
            return ExitCode::FAILURE;
        }
    };
    println!(
        "mrwolf: analyzed {} objects in {:?}; wrote {} ({:.1} MB)",
        briefcase.object_count(),
        started.elapsed(),
        sidecar_path.display(),
        bytes as f64 / 1e6,
    );
    if let Some(db_dir) = db_dir {
        match record_analysis(&db_dir, &file, &briefcase) {
            Ok(()) => println!("mrwolf: per-type stats recorded in {}", db_dir.display()),
            Err(error) => {
                eprintln!("mrwolf: could not write to the store: {error}");
                return ExitCode::FAILURE;
            }
        }
    }
    ExitCode::SUCCESS
}

/// `mrwolf open <file.briefcase> [--top N]` (P2-9): the snapshot's summary and top
/// types by shallow size; with a sidecar, also top types and top dominator objects by
/// retained size.
pub fn open(mut args: Args) -> ExitCode {
    let mut top = 15;
    let mut file = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--top" => {
                let Some(value) = args.next() else {
                    return usage("open <file.briefcase> [--top N]");
                };
                let Ok(value) = value.parse() else {
                    return usage("open <file.briefcase> [--top N]");
                };
                top = value;
            }
            _ => file = Some(PathBuf::from(arg)),
        }
    }
    let Some(file) = file else {
        return usage("open <file.briefcase> [--top N]");
    };
    let Some(briefcase) = open_briefcase(&file) else {
        return ExitCode::FAILURE;
    };
    print_summary(&file, &briefcase);

    let mut stats = wolf_analysis::type_stats(&briefcase, None);
    stats.sort_by_key(|row| std::cmp::Reverse(row.shallow_bytes));
    println!("\nTOP TYPES BY SHALLOW SIZE");
    println!(
        "{:>12} {:>12} {:>12}  TYPE",
        "OBJECTS", "SHALLOW", "RETAINED"
    );
    print_type_rows(stats.iter().take(top));

    let sidecar_path = wolf_analysis::sidecar_path(&file);
    let Ok(sidecar) = Sidecar::open(&sidecar_path) else {
        println!("\n{NO_SIDECAR} ({})", sidecar_path.display());
        return ExitCode::SUCCESS;
    };
    let mut retained = wolf_analysis::type_stats(&briefcase, Some(sidecar.retained()));
    retained.sort_by_key(|row| std::cmp::Reverse(row.retained_bytes.unwrap_or(0)));
    println!("\nTOP TYPES BY RETAINED SIZE");
    println!(
        "{:>12} {:>12} {:>12}  TYPE",
        "OBJECTS", "SHALLOW", "RETAINED"
    );
    print_type_rows(retained.iter().take(top));

    // Top dominators: the individual objects with the largest retained subtrees.
    let mut dominators: Vec<(usize, u64)> =
        sidecar.retained().iter().copied().enumerate().collect();
    dominators.sort_by_key(|&(_, bytes)| std::cmp::Reverse(bytes));
    println!("\nTOP DOMINATORS");
    println!(
        "{:>18} {:>12} {:>12}  TYPE",
        "ADDRESS", "SHALLOW", "RETAINED"
    );
    for &(object, retained) in dominators.iter().take(top) {
        println!(
            "{:>18} {:>12} {:>12}  {}",
            format!("{:#x}", briefcase.obj_address()[object]),
            human_bytes(briefcase.size_of(object)),
            human_bytes(retained),
            briefcase.type_name(briefcase.obj_type()[object]),
        );
    }
    ExitCode::SUCCESS
}

/// `mrwolf diff <a.briefcase> <b.briefcase> [--top N]` (P2-8): type growth from `a`
/// to `b`, ranked by retained delta when both sides have sidecars, else by shallow
/// delta.
pub fn diff(mut args: Args) -> ExitCode {
    let mut top = 15;
    let mut files = Vec::with_capacity(2);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--top" => {
                let Some(value) = args.next() else {
                    return usage("diff <a.briefcase> <b.briefcase> [--top N]");
                };
                let Ok(value) = value.parse() else {
                    return usage("diff <a.briefcase> <b.briefcase> [--top N]");
                };
                top = value;
            }
            _ => files.push(PathBuf::from(arg)),
        }
    }
    let [file_a, file_b] = match files.as_slice() {
        [a, b] => [a.clone(), b.clone()],
        _ => return usage("diff <a.briefcase> <b.briefcase> [--top N]"),
    };
    let (Some(a), Some(b)) = (open_briefcase(&file_a), open_briefcase(&file_b)) else {
        return ExitCode::FAILURE;
    };
    let sidecar_a = Sidecar::open(&wolf_analysis::sidecar_path(&file_a)).ok();
    let sidecar_b = Sidecar::open(&wolf_analysis::sidecar_path(&file_b)).ok();
    let retained_a = sidecar_a.as_ref().map(Sidecar::retained);
    let retained_b = sidecar_b.as_ref().map(Sidecar::retained);
    let both_retained = retained_a.is_some() && retained_b.is_some();
    let mut rows = wolf_analysis::diff(&a, &b, retained_a, retained_b);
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

    println!("diff {} → {}", file_a.display(), file_b.display());
    let heap = |briefcase: &Briefcase| {
        (0..briefcase.object_count())
            .map(|i| briefcase.size_of(i))
            .sum::<u64>()
    };
    println!(
        "heap {} → {} ({:+})\n",
        human_bytes(heap(&a)),
        human_bytes(heap(&b)),
        human_delta(heap(&a), heap(&b)),
    );
    println!(
        "{:>12} {:>12} {:>12}  TYPE",
        "OBJECTS Δ", "SHALLOW Δ", "RETAINED Δ"
    );
    for row in rows.iter().take(top) {
        let retained = row
            .retained_delta()
            .map_or_else(|| "-".to_owned(), human_delta_i64);
        println!(
            "{:>12} {:>12} {:>12}  {}",
            signed(row.objects_delta()),
            human_delta_i64(row.shallow_delta()),
            retained,
            row.name,
        );
    }
    if rows.is_empty() {
        println!("(no type grew)");
    }
    if !both_retained {
        println!("\nretained deltas need sidecars on both files: `mrwolf analyze <file>`");
    }
    ExitCode::SUCCESS
}

/// `mrwolf path <file.briefcase> <type>` (P2-7): the shortest reference chain keeping
/// the type's largest object alive — the "why is it in memory?" answer.
pub fn path(args: Args) -> ExitCode {
    let mut positional = Vec::with_capacity(2);
    for arg in args {
        positional.push(arg);
    }
    let (file, type_name) = match positional.as_slice() {
        [file, type_name] => (PathBuf::from(file), type_name.clone()),
        _ => return usage("path <file.briefcase> <type>"),
    };
    let Some(briefcase) = open_briefcase(&file) else {
        return ExitCode::FAILURE;
    };
    let sidecar_path = wolf_analysis::sidecar_path(&file);
    let sidecar = match Sidecar::open(&sidecar_path) {
        Ok(sidecar) => sidecar,
        Err(_) => {
            eprintln!("mrwolf: {NO_SIDECAR}");
            return ExitCode::FAILURE;
        }
    };
    match wolf_analysis::path_to_root(&briefcase, &sidecar, &type_name) {
        Some(path) => {
            let root = path.root_kind.map(root_kind_name).unwrap_or("unknown root");
            println!("why {} is alive:", type_name);
            for (i, step) in path.steps.iter().enumerate() {
                if i == 0 {
                    println!(
                        "  {} → {} @ {:#x} ({} shallow)",
                        root,
                        step.type_name,
                        step.address,
                        human_bytes(step.shallow_bytes),
                    );
                } else {
                    println!(
                        "  {}→ {} @ {:#x} ({} shallow)",
                        "  ".repeat(i),
                        step.type_name,
                        step.address,
                        human_bytes(step.shallow_bytes),
                    );
                }
            }
            ExitCode::SUCCESS
        }
        None => {
            println!(
                "mrwolf: no path: type {type_name:?} not found, or unreachable in the snapshot"
            );
            ExitCode::FAILURE
        }
    }
}

/// Opens and validates a briefcase; reports the error, returns `None`.
fn open_briefcase(file: &Path) -> Option<Briefcase> {
    match Briefcase::open(file) {
        Ok(briefcase) => Some(briefcase),
        Err(error) => {
            eprintln!("mrwolf: {}: {error}", file.display());
            None
        }
    }
}

/// Records the artifact-index row and the per-type stats of one analyzed snapshot
/// (P2-5). The store is single-writer: a host running on the same `--db` makes this
/// fail, like `mrwolf snapshot --db`.
fn record_analysis(db_dir: &Path, file: &Path, briefcase: &Briefcase) -> Result<(), String> {
    let sidecar_path = wolf_analysis::sidecar_path(file);
    let sidecar = Sidecar::open(&sidecar_path).map_err(|error| error.to_string())?;
    let stats = wolf_analysis::type_stats(briefcase, Some(sidecar.retained()));
    let file_name = file
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| format!("bad file name: {}", file.display()))?
        .to_owned();
    let metadata: serde_json::Value =
        serde_json::from_str(briefcase.metadata()).map_err(|error| error.to_string())?;
    let nanos = metadata["captured_ns"].as_i64().unwrap_or(0);
    let target: TargetId = metadata["target_id"]
        .as_str()
        .unwrap_or_default()
        .parse()
        .map_err(|error| format!("metadata target_id: {error}"))?;

    let mut store = Store::open(db_dir.join(STORAGE_FILE)).map_err(|e| e.to_string())?;
    store
        .register_target(target.clone(), wolf_contract::Timestamp::from_nanos(nanos))
        .map_err(|e| e.to_string())?;
    store
        .index_artifact(&ArtifactRow {
            path: file_name.clone(),
            kind: ARTIFACT_KIND_BRIEFCASE.to_owned(),
            target,
            ts: wolf_contract::Timestamp::from_nanos(nanos),
            command_id: metadata["command_id"].as_str().map(str::to_owned),
            reason: metadata["reason"].as_str().unwrap_or("analysis").to_owned(),
            size_bytes: std::fs::metadata(file).map_err(|e| e.to_string())?.len(),
            objects: briefcase.object_count() as u64,
            pause_ms: metadata["pause_ms"].as_f64().unwrap_or(0.0),
        })
        .map_err(|e| e.to_string())?;
    store
        .insert_snapshot_types(
            &stats
                .iter()
                .map(|row| SnapshotTypeRow {
                    artifact: file_name.clone(),
                    type_name: row.name.clone(),
                    objects: row.objects,
                    shallow_bytes: row.shallow_bytes,
                    retained_bytes: row.retained_bytes,
                })
                .collect::<Vec<_>>(),
        )
        .map_err(|e| e.to_string())?;
    Ok(())
}

/// The snapshot's one-line summary: who, when, how big, what the capture cost.
fn print_summary(file: &Path, briefcase: &Briefcase) {
    let metadata: serde_json::Value =
        serde_json::from_str(briefcase.metadata()).unwrap_or_else(|_| serde_json::json!({}));
    let heap: u64 = (0..briefcase.object_count())
        .map(|i| briefcase.size_of(i))
        .sum();
    println!(
        "{}: {} objects, {} edges, {} types, heap {}",
        file.display(),
        briefcase.object_count(),
        briefcase.edge_targets().len(),
        briefcase.type_count(),
        human_bytes(heap),
    );
    println!(
        "target {} on {}, captured at {} ns, dump GC #{}, pause {:.1} ms, reason {:?}",
        metadata["target_id"].as_str().unwrap_or("?"),
        metadata["host"].as_str().unwrap_or("?"),
        metadata["captured_ns"],
        metadata["gc_number"],
        metadata["pause_ms"].as_f64().unwrap_or(0.0),
        metadata["reason"].as_str().unwrap_or("?"),
    );
    let unknown = metadata["unknown_type_objects"].as_u64().unwrap_or(0);
    if unknown > 0 {
        println!(
            "warning: {unknown} objects have unknown types (!unknown:<methodtable>); \
             another tracing session likely held the runtime's Type keyword during the \
             capture — see docs/collector-dotnet.md §6.2"
        );
    }
}

fn print_type_rows<'a>(rows: impl Iterator<Item = &'a TypeStats>) {
    for row in rows {
        let retained = row
            .retained_bytes
            .map_or_else(|| "-".to_owned(), human_bytes);
        println!(
            "{:>12} {:>12} {:>12}  {}",
            row.objects,
            human_bytes(row.shallow_bytes),
            retained,
            row.name,
        );
    }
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

fn signed(value: i64) -> String {
    format!("{value:+}")
}

fn human_delta(a: u64, b: u64) -> String {
    human_delta_i64(b as i64 - a as i64)
}

fn human_delta_i64(delta: i64) -> String {
    let sign = if delta < 0 { "-" } else { "+" };
    let bytes = delta.unsigned_abs();
    format!("{sign}{}", human_bytes(bytes))
}

fn usage(command: &str) -> ExitCode {
    eprintln!("usage: mrwolf {command}");
    ExitCode::from(2)
}
