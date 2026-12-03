//! `mrwolf [--db DIR] <pid>...` — attach to running .NET processes and collect until
//! ctrl-c. `mrwolf watch [--db DIR] [pid]...` — the same, with a live terminal view
//! (P1-9); without pids it first shows a target picker. `mrwolf snapshot [--out DIR]
//! <pid>` — capture one heap dump and build its `.briefcase` (P2-1/P2-2). `mrwolf
//! analyze/open/diff/path <file.briefcase>...` — snapshot analysis (P2-5..P2-9). Thin:
//! argument parsing and the final report; the logic is in the libraries.

mod analysis_cli;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use analysis_cli::Args;
use wolf_contract::{Command, CommandId, CommandStatus, Timestamp};
use wolf_dotnet::COMMAND_HEAP_SNAPSHOT;
use wolf_host::{
    HostConfig, SnapshotLimits, SnapshotManager, SnapshotReport, run, unknown_types_warning,
};
use wolf_storage::{STORAGE_FILE, Storage, Store};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1).peekable();
    if args.next_if_eq("snapshot").is_some() {
        return snapshot(args);
    }
    if args.next_if_eq("analyze").is_some() {
        return analysis_cli::analyze(args);
    }
    if args.next_if_eq("open").is_some() {
        return analysis_cli::open(args);
    }
    if args.next_if_eq("diff").is_some() {
        return analysis_cli::diff(args);
    }
    if args.next_if_eq("path").is_some() {
        return analysis_cli::path(args);
    }
    if args.next_if_eq("situation").is_some() {
        return situation(args);
    }
    if args.next_if_eq("allocs").is_some() {
        return allocs(args);
    }
    let mut config = HostConfig::default();
    let mut watch = false;
    if args.next_if_eq("watch").is_some() {
        watch = true;
    }
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--db" => {
                let Some(path) = args.next() else {
                    return usage();
                };
                config.db_dir = PathBuf::from(path);
            }
            "--help" | "-h" => {
                usage();
                return ExitCode::SUCCESS;
            }
            _ => match arg.parse::<u32>() {
                Ok(pid) => config.pids.push(pid),
                Err(_) => {
                    eprintln!("mrwolf: not a pid: {arg:?}");
                    return usage();
                }
            },
        }
    }
    if watch {
        config.watch = true;
        if config.pids.is_empty() {
            // No pids on the command line: pick targets interactively.
            let Some(picked) = wolf_host::pick_targets() else {
                return ExitCode::SUCCESS; // cancelled, or nothing to attach to
            };
            config.pids = picked.pids;
        }
    }
    if config.pids.is_empty() {
        return usage();
    }

    match run(&config) {
        Ok(report) => {
            println!(
                "mrwolf: done in {:?}: {} target(s) attached, {} detached; \
                 {} events ({} dropped, {} bytes); wrote {} points, {} events; \
                 {} sampler errors",
                report.uptime,
                report.attached,
                report.detached,
                report.sources.events,
                report.sources.dropped,
                report.sources.bytes,
                report.storage.points_written,
                report.storage.events_written,
                report.sample_errors,
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("mrwolf: {error}");
            ExitCode::FAILURE
        }
    }
}

/// `mrwolf snapshot [--db <dir>] [--out <dir>] <pid>`: run one `heap_snapshot` command
/// (P2-1/P2-2 capture and build, P2-4 limits and reporting). With `--db`, the snapshot
/// events and the artifact-index row land in that store. Needs a tokio driver for the
/// IPC request/response parts, like the host's `wolf-runtime` thread.
fn snapshot(mut args: Args) -> ExitCode {
    let mut out_dir = std::env::temp_dir();
    let mut db_dir: Option<PathBuf> = None;
    let mut pid = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--out" => {
                let Some(path) = args.next() else {
                    return usage();
                };
                out_dir = PathBuf::from(path);
            }
            "--db" => {
                let Some(path) = args.next() else {
                    return usage();
                };
                db_dir = Some(PathBuf::from(path));
            }
            _ => match arg.parse::<u32>() {
                Ok(value) => pid = Some(value),
                Err(_) => {
                    eprintln!("mrwolf: not a pid: {arg:?}");
                    return usage();
                }
            },
        }
    }
    let Some(pid) = pid else {
        return usage();
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("mrwolf: {error}");
            return ExitCode::FAILURE;
        }
    };
    let handle = runtime.handle().clone();
    std::thread::Builder::new()
        .name("wolf-runtime".into())
        .spawn(move || runtime.block_on(std::future::pending::<()>()))
        .expect("wolf-runtime");

    let target = match wolf_host::target_id(pid) {
        Ok(target) => target,
        Err(error) => {
            eprintln!("mrwolf: {error}");
            return ExitCode::FAILURE;
        }
    };
    let command = Command {
        command_id: CommandId(format!("cli-{}", Timestamp::now().as_nanos())),
        target,
        name: COMMAND_HEAP_SNAPSHOT.to_owned(),
        reason: "cli snapshot".to_owned(),
        params: Default::default(),
    };

    let mut manager = SnapshotManager::new(SnapshotLimits::default());
    let report = manager.execute(&command, pid, &out_dir, &handle);

    match report.result.status {
        CommandStatus::Done => {
            let artifact = report.artifact.as_ref().expect("done carries the row");
            println!(
                "mrwolf: snapshot of {pid}: {} objects, GC pause {:.1} ms",
                artifact.objects, artifact.pause_ms,
            );
            println!(
                "mrwolf: briefcase {} ({:.1} MB)",
                out_dir.join(&artifact.path).display(),
                artifact.size_bytes as f64 / 1e6,
            );
            if let Some(warning) = unknown_types_warning(&report) {
                eprintln!("mrwolf: warning: {warning}");
            }
        }
        CommandStatus::Rejected | CommandStatus::Failed => {
            let status = match report.result.status {
                CommandStatus::Rejected => "rejected",
                _ => "failed",
            };
            eprintln!(
                "mrwolf: snapshot {status}: {}",
                report
                    .result
                    .message
                    .as_deref()
                    .unwrap_or("no reason given")
            );
        }
    }

    if let Some(db_dir) = db_dir {
        // The store is single-writer: a host running on the same `--db` makes this fail.
        match persist_snapshot_report(&db_dir, &report) {
            Ok(()) => println!(
                "mrwolf: events and artifact index updated in {}",
                db_dir.display()
            ),
            Err(error) => eprintln!("mrwolf: could not write to the store: {error}"),
        }
    }

    match report.result.status {
        CommandStatus::Done => ExitCode::SUCCESS,
        _ => ExitCode::FAILURE,
    }
}

/// Writes the snapshot's events and artifact-index row into the store under `db_dir`.
fn persist_snapshot_report(db_dir: &Path, report: &SnapshotReport) -> Result<(), String> {
    let mut store = Store::open(db_dir.join(STORAGE_FILE)).map_err(|e| e.to_string())?;
    let target = report.events[0].target.clone();
    store
        .register_target(target, report.events[0].ts)
        .map_err(|e| e.to_string())?;
    store
        .insert_events(&report.events)
        .map_err(|e| e.to_string())?;
    if let Some(artifact) = &report.artifact {
        store.index_artifact(artifact).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// `mrwolf situation [--db <dir>] [--minutes N] <target>` (P3-1): the compact report —
/// heap, activity, process, recent GCs, latest snapshot. Read-only: works against the
/// store only when no host holds it (DuckDB single-writer).
fn situation(mut args: Args) -> ExitCode {
    let mut db_dir = PathBuf::from("wolf.db");
    let mut minutes = 60u64;
    let mut target = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--db" => {
                let Some(path) = args.next() else {
                    return usage();
                };
                db_dir = PathBuf::from(path);
            }
            "--minutes" => {
                let Some(value) = args.next() else {
                    return usage();
                };
                let Ok(value) = value.parse() else {
                    return usage();
                };
                minutes = value;
            }
            _ => target = Some(arg),
        }
    }
    let Some(target) = target else {
        return usage();
    };
    let target = match target.parse() {
        Ok(target) => target,
        Err(error) => {
            eprintln!("mrwolf: bad target {target:?}: {error}");
            return usage();
        }
    };
    let store = match wolf_storage::QueryStore::open(&db_dir) {
        Ok(store) => store,
        Err(error) => {
            eprintln!("mrwolf: cannot open {}: {error}", db_dir.display());
            return ExitCode::FAILURE;
        }
    };
    match wolf_host::gather_situation(&store, &target, std::time::Duration::from_secs(minutes * 60))
    {
        Ok(input) => {
            for line in wolf_analysis::situation(&input) {
                println!("{line}");
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("mrwolf: situation: {error}");
            ExitCode::FAILURE
        }
    }
}

/// `mrwolf allocs <pid> [--seconds N] [--top N] [--folded]` (P3-2/P3-4): sample
/// allocations with stacks (GCAllocationTick at Verbose + rundown), then print the top
/// types and stacks by sampled bytes, and the per-second gen0/LOH estimate (P3-3).
/// With `--folded`, print folded stacks (root;...;leaf bytes) for flame graphs instead.
fn allocs(mut args: Args) -> ExitCode {
    let mut seconds = 30u64;
    let mut top = 15usize;
    let mut folded = false;
    let mut pid = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--seconds" => {
                let Some(value) = args.next() else {
                    return usage();
                };
                let Ok(value) = value.parse::<u64>() else {
                    return usage();
                };
                seconds = value.clamp(1, 3600);
            }
            "--top" => {
                let Some(value) = args.next() else {
                    return usage();
                };
                let Ok(value) = value.parse() else {
                    return usage();
                };
                top = value;
            }
            "--folded" => folded = true,
            _ => match arg.parse::<u32>() {
                Ok(value) => pid = Some(value),
                Err(_) => {
                    eprintln!("mrwolf: not a pid: {arg:?}");
                    return usage();
                }
            },
        }
    }
    let Some(pid) = pid else {
        return usage();
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("mrwolf: {error}");
            return ExitCode::FAILURE;
        }
    };
    let handle = runtime.handle().clone();
    std::thread::Builder::new()
        .name("wolf-runtime".into())
        .spawn(move || runtime.block_on(std::future::pending::<()>()))
        .expect("wolf-runtime");

    eprintln!("mrwolf: sampling allocations of {pid} for {seconds} s (plus the rundown)…");
    let capture = match wolf_host::capture_allocs(pid, std::time::Duration::from_secs(seconds), &handle)
    {
        Ok(capture) => capture,
        Err(error) => {
            eprintln!("mrwolf: allocs {pid}: {error}");
            return ExitCode::FAILURE;
        }
    };

    if folded {
        for row in &capture.rows {
            if row.frames.is_empty() {
                continue;
            }
            let frames: Vec<&str> = row.frames.iter().rev().map(String::as_str).collect();
            println!("{} {}", frames.join(";"), row.row.bytes);
        }
        return ExitCode::SUCCESS;
    }

    println!(
        "sampled {} ticks, {:.1} MB total, {} methods ({} rundown events){}",
        capture.ticks,
        capture.rows.iter().map(|r| r.row.bytes).sum::<u64>() as f64 / 1e6,
        capture.methods,
        capture.rundown_events,
        if capture.unreadable > 0 {
            format!(", {} unreadable events", capture.unreadable)
        } else {
            String::new()
        },
    );

    let per_second = capture.ring.per_second();
    if !per_second.is_empty() {
        println!("\nSAMPLED RATE (per second, gen0 / LOH)");
        for (second, small, large) in &per_second {
            println!(
                "  +{second:>3}s  {:>8.1} / {:>8.1} MB",
                *small as f64 / 1e6,
                *large as f64 / 1e6,
            );
        }
    }

    // Top types: aggregate the (type, stack) rows per type.
    let mut by_type: std::collections::HashMap<&str, (u64, u64)> = std::collections::HashMap::new();
    for row in &capture.rows {
        let entry = by_type.entry(row.type_name.as_str()).or_default();
        entry.0 += row.row.bytes;
        entry.1 += row.row.samples;
    }
    let mut by_type: Vec<_> = by_type.into_iter().collect();
    by_type.sort_by_key(|(_, (bytes, _))| std::cmp::Reverse(*bytes));
    println!("\nTOP ALLOCATING TYPES");
    println!("{:>12} {:>10}  TYPE", "BYTES", "SAMPLES");
    for (name, (bytes, samples)) in by_type.iter().take(top) {
        println!("{:>12} {:>10}  {}", human_bytes(*bytes), samples, name);
    }

    println!("\nTOP STACKS");
    for row in capture.rows.iter().take(top) {
        println!("{:>12}  {}", human_bytes(row.row.bytes), row.type_name);
        if row.frames.is_empty() {
            println!("    (no stack)");
        }
        for frame in &row.frames {
            println!("    {frame}");
        }
    }
    ExitCode::SUCCESS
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

fn usage() -> ExitCode {
    eprintln!(
        "mrwolf {} — attach to running .NET processes and store their telemetry\n\
         usage: mrwolf [--db <dir>] <pid>...\n\
         \x20       mrwolf watch [--db <dir>] [pid]...\n\
         \x20       mrwolf snapshot [--out <dir>] [--db <dir>] <pid>\n\
         \x20       mrwolf analyze [--db <dir>] <file.briefcase>\n\
         \x20       mrwolf open <file.briefcase> [--top N]\n\
         \x20       mrwolf diff <a.briefcase> <b.briefcase> [--top N]\n\
         \x20       mrwolf path <file.briefcase> <type>\n\
         \x20       mrwolf situation [--db <dir>] [--minutes N] <target>\n\
         \x20       mrwolf allocs [--seconds N] [--top N] [--folded] <pid>\n\
         \n\
         watch         collect and show a live terminal view (charts, GC log, storage\n\
         \x20             queries, `s` for a heap snapshot of the focused target);\n\
         \x20             without pids, pick targets interactively\n\
         snapshot      take one heap snapshot and build its .briefcase (default dir:\n\
         \x20             temp); with --db, also record events and the artifact index\n\
         analyze       compute dominators, retained sizes and path-to-root parents;\n\
         \x20             writes <file>.briefcase.analysis (with --db, records the\n\
         \x20             per-type stats table)\n\
         open          snapshot summary, top types, top dominators\n\
         diff          type growth between two snapshots\n\
         path          the reference chain keeping a type alive (needs `analyze`)\n\
         situation     compact report on a target: heap, activity, process, recent\n\
         \x20             GCs, latest snapshot (reads the store; stop the host first)\n\
         allocs        sample allocations with call stacks: top types, top stacks,\n\
         \x20             per-second gen0/LOH estimate; --folded writes folded stacks\n\
         \x20             for flame graphs (e.g. inferno)\n\
         --db <dir>    store directory; everything lands in storage.duckdb inside it\n\
         \x20             (default: wolf.db)\n\
         <pid>...      pids of .NET processes to watch; stop with ctrl-c",
        env!("CARGO_PKG_VERSION")
    );
    ExitCode::from(2)
}
