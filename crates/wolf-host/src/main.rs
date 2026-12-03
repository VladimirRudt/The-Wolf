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
         --db <dir>    store directory; everything lands in storage.duckdb inside it\n\
         \x20             (default: wolf.db)\n\
         <pid>...      pids of .NET processes to watch; stop with ctrl-c",
        env!("CARGO_PKG_VERSION")
    );
    ExitCode::from(2)
}
