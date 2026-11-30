//! `mrwolf [--db DIR] <pid>...` — attach to running .NET processes and collect until
//! ctrl-c. `mrwolf watch [--db DIR] [pid]...` — the same, with a live terminal view
//! (P1-9); without pids it first shows a target picker. Thin: argument parsing and the
//! final report; the logic is in the library.

use std::path::PathBuf;
use std::process::ExitCode;

use wolf_host::{HostConfig, run};

fn main() -> ExitCode {
    let mut config = HostConfig::default();
    let mut watch = false;
    let mut args = std::env::args().skip(1).peekable();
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

fn usage() -> ExitCode {
    eprintln!(
        "mrwolf {} — attach to running .NET processes and store their telemetry\n\
         usage: mrwolf [--db <dir>] <pid>...\n\
         \x20       mrwolf watch [--db <dir>] [pid]...\n\
         \n\
         watch         collect and show a live terminal view (charts, GC log, storage\n\
         \x20             queries); without pids, pick targets interactively\n\
         --db <dir>    store directory; everything lands in storage.duckdb inside it\n\
         \x20             (default: wolf.db)\n\
         <pid>...      pids of .NET processes to watch; stop with ctrl-c",
        env!("CARGO_PKG_VERSION")
    );
    ExitCode::from(2)
}
