# Mr. Wolf

> "Got a situation? Call Mr. Wolf."

Mr. Wolf is an AI-targeted memory profiler for .NET. It attaches to an already-running
process — no restart, no agent — streams memory telemetry over the diagnostics socket
(EventPipe), stores it locally in a single-file DuckDB layout, and is built to feed an LLM
small, pre-computed answers about *what happened and why* instead of raw data dumps.

**Status: early development.** Working today: attach to .NET 6+ processes, live GC/EventCounter
telemetry + OS memory, single-file storage (`storage.duckdb`) holding every session for
cross-session comparison. Heap snapshots (`.briefcase`), analysis, rules and the MCP
server are in progress.

## Quickstart

```sh
# Terminal 1: something to watch
dotnet run --project samples/LeakyOrderService    # prints its PID

# Terminal 2: collect (add `watch` for the live web dashboard)
cargo run -p wolf-host -- 4812                    # ctrl-c to stop
cargo run -p wolf-host -- watch 4812              # same, with the dashboard in your browser
cargo run -p wolf-host -- watch                   # no pids needed: attach from the dashboard
```

The `watch` dashboard (served on 127.0.0.1, `--port` to pin it) is the whole toolbox in
a browser: live heap/process charts (Angular + ECharts — zoom, pan, tooltips), a GC
log, a process picker that attaches targets at runtime, and a command console exposing
every CLI/MCP feature — `situation`, `snapshot`, `allocs`, `series`, `markers`, and the
snapshot-file analyses (`open`, `types`, `dominators`, `diff`, `path`, `analyze`). File
arguments default to the snapshots taken in the session. UI source and rebuild
instructions live in [crates/wolf-host/web](crates/wolf-host/web/README.md).

Telemetry lands in `wolf.db/storage.duckdb` — one file with `targets`, `series`,
`points` and `events` for every session. See [INSTALL.md](INSTALL.md) for
prerequisites.

## How it works

- **Collectors are sensors and actuators** — they measure and execute commands (e.g. heap
  snapshot); they never analyze or decide.
- **The host is plain threads and bounded channels**: one session thread per target
  (decode + map + lifecycle), one process sampler, and one DB writer thread that owns
  the store file. Backpressure is explicit; shutdown drains the queue.
- **Storage is a single file**: `storage.duckdb` holds every session's points and events,
  so comparing profiling sessions is a plain query. No retention — data accumulates at
  full resolution.
- **Everything is versioned** (wire protocols, file formats) from day one.

The collector spec lives in [docs/collector-dotnet.md](docs/collector-dotnet.md); scalability
reasoning in [docs/scalability-notes.md](docs/scalability-notes.md). The review plan for the
first version is in [docs/review-plan.md](docs/review-plan.md).

## Repository layout

```
crates/
  wolf-contract    collector-agnostic types: targets, series, points, events, commands
  wolf-ipc         .NET diagnostics socket client (discover, ProcessInfo, EventPipe)
  wolf-nettrace    .nettrace (EventPipe stream) parser
  wolf-dotnet      GC correlation, EventCounters decoding, catalogue mapping
  wolf-process     OS process memory sampling (Linux /proc, Windows API)
  wolf-storage     Storage trait; single-file DuckDB layout + read-only query layer
  wolf-host        the collector host: session/sampler/writer threads, CLI (mrwolf)
  wolf-briefcase   heap snapshot file format (later phases)
samples/           .NET 10 apps with known memory behaviour (see samples/README.md)
testdata/          recorded golden streams for parser tests
docs/              collector spec, briefcase format, scalability notes, review plan
```

## License

GPL-3.0-only.
