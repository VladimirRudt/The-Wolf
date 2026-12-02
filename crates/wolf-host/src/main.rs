//! `mrwolf [--db DIR] <pid>...` — attach to running .NET processes and collect until
//! ctrl-c. `mrwolf watch [--db DIR] [pid]...` — the same, with a live terminal view
//! (P1-9); without pids it first shows a target picker. `mrwolf snapshot [--out DIR]
//! <pid>` — capture one heap dump and build its `.briefcase` (P2-1/P2-2). Thin:
//! argument parsing and the final report; the logic is in the library.

use std::path::PathBuf;
use std::process::ExitCode;

use wolf_briefcase::{BuildInfo, briefcase_file_name, build_briefcase};
use wolf_contract::Timestamp;
use wolf_host::{HostConfig, run};

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1).peekable();
    if args.next_if_eq("snapshot").is_some() {
        return snapshot(args);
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

/// `mrwolf snapshot [--out <dir>] <pid>`: capture one heap dump and build its
/// `.briefcase` (P2-1 capture, P2-2 build). Needs a tokio driver for the IPC
/// request/response parts, like the host's `wolf-runtime` thread.
fn snapshot(mut args: std::iter::Peekable<std::iter::Skip<std::env::Args>>) -> ExitCode {
    let mut out_dir = std::env::temp_dir();
    let mut pid = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--out" => {
                let Some(path) = args.next() else {
                    return usage();
                };
                out_dir = PathBuf::from(path);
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

    let host = wolf_host::host_name();
    let captured_ns = Timestamp::now().as_nanos();
    let outcome = match wolf_host::capture_heap_dump(pid, &out_dir, &handle) {
        Ok(outcome) => outcome,
        Err(error) => {
            eprintln!("mrwolf: {error}");
            return ExitCode::FAILURE;
        }
    };
    println!(
        "mrwolf: snapshot of {pid}: {} objects, {} edges, {} types, {} roots; \
         GC #{} paused the app {:.1} ms",
        outcome.nodes,
        outcome.edges,
        outcome.types,
        outcome.roots,
        outcome.gc_number,
        outcome.pause_ns as f64 / 1e6,
    );
    if outcome.unreadable > 0 {
        println!("mrwolf: {} dump events were unreadable", outcome.unreadable);
    }

    let target_id = match wolf_host::target_id(pid) {
        Ok(id) => id.to_string(),
        Err(_) => format!("pid:{pid}@{host}"), // the process may already be gone
    };
    let info = BuildInfo {
        target_id,
        pid,
        host: host.clone(),
        captured_ns,
        gc_number: outcome.gc_number,
        pause_ns: outcome.pause_ns,
        runtime_version: None, // not collected yet (P2-4 metadata plumbing)
        reason: "cli snapshot".into(),
        command_id: None,
        collector_version: env!("CARGO_PKG_VERSION").to_owned(),
    };
    let briefcase_path = out_dir.join(briefcase_file_name(&host, pid, captured_ns));
    match build_briefcase(&outcome.spool_path, &briefcase_path, &info) {
        Ok(stats) => {
            // The spool was the build's raw material; the briefcase replaces it.
            let _ = std::fs::remove_file(&outcome.spool_path);
            println!(
                "mrwolf: briefcase {} ({:.1} MB): {} objects, {} edges, {} roots",
                briefcase_path.display(),
                stats.bytes as f64 / 1e6,
                stats.objects,
                stats.edges,
                stats.roots,
            );
            if stats.dropped_edges > 0 || stats.dropped_roots > 0 || stats.unknown_type_objects > 0
            {
                println!(
                    "mrwolf: build dropped {} edges and {} roots outside the heap; \
                     {} objects have an unnamed type",
                    stats.dropped_edges, stats.dropped_roots, stats.unknown_type_objects,
                );
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            let _ = std::fs::remove_file(&outcome.spool_path);
            eprintln!("mrwolf: briefcase build failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn usage() -> ExitCode {
    eprintln!(
        "mrwolf {} — attach to running .NET processes and store their telemetry\n\
         usage: mrwolf [--db <dir>] <pid>...\n\
         \x20       mrwolf watch [--db <dir>] [pid]...\n\
         \x20       mrwolf snapshot [--out <dir>] <pid>\n\
         \n\
         watch         collect and show a live terminal view (charts, GC log, storage\n\
         \x20             queries); without pids, pick targets interactively\n\
         snapshot      capture one heap dump and build its .briefcase (default dir:\n\
         \x20             temp)\n\
         --db <dir>    store directory; everything lands in storage.duckdb inside it\n\
         \x20             (default: wolf.db)\n\
         <pid>...      pids of .NET processes to watch; stop with ctrl-c",
        env!("CARGO_PKG_VERSION")
    );
    ExitCode::from(2)
}
