//! `wolf-mcp`: the MCP server binary (`docs/roadmap.md` Phase 4). Newline-delimited
//! JSON-RPC over stdio; flags choose the store and artifact directories.

use std::path::PathBuf;
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut db_dir = PathBuf::from("wolf.db");
    let mut artifacts_dir = std::env::temp_dir();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--db" => {
                let Some(path) = args.next() else {
                    return usage();
                };
                db_dir = PathBuf::from(path);
            }
            "--artifacts" => {
                let Some(path) = args.next() else {
                    return usage();
                };
                artifacts_dir = PathBuf::from(path);
            }
            _ => return usage(),
        }
    }

    // The diagnostics IPC needs a Tokio reactor; the server loop itself is blocking
    // stdio, so the runtime lives on its own thread (same pattern as the host's
    // `snapshot` command).
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("wolf-mcp: cannot start the runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let handle = runtime.handle().clone();
    std::thread::Builder::new()
        .name("wolf-runtime".into())
        .spawn(move || runtime.block_on(std::future::pending::<()>()))
        .expect("wolf-runtime");

    if let Err(error) = std::fs::create_dir_all(&artifacts_dir) {
        eprintln!(
            "wolf-mcp: cannot create artifact dir {}: {error}",
            artifacts_dir.display()
        );
        return ExitCode::FAILURE;
    }
    let ctx = wolf_mcp::Context::open(&db_dir, &artifacts_dir, handle);
    if let Err(error) = wolf_mcp::run_stdio(&ctx) {
        eprintln!("wolf-mcp: stdio: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn usage() -> ExitCode {
    eprintln!("usage: wolf-mcp [--db <dir>] [--artifacts <dir>]");
    ExitCode::from(2)
}
