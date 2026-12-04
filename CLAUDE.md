# Mr. Wolf — guide for AI assistants

Mr. Wolf is an AI-targeted .NET memory profiler written in Rust. Collectors attach to running .NET processes over the diagnostics socket (EventPipe), stream memory telemetry, capture heap snapshots (`.briefcase` files), and expose pre-computed analysis to an LLM through MCP tools.

## Read before working

- `docs/architecture.md` — overall design, component boundaries, collector contract, decisions. **Always read this first.**
- `docs/roadmap.md` — phased tasks with "Done when" criteria. Work on one task ID at a time.
- `docs/collector-dotnet.md` — .NET collector and OS process collector spec (IPC, EventPipe, metric catalogue, snapshots).
- `docs/briefcase-format.md` — heap snapshot file format (memory-mapped, columnar, CSR graph).

## Ground rules

1. Respect component boundaries: collectors measure and execute commands; they never analyze, detect anomalies, or store long-term.
2. Protocol details marked *(verify)* in the docs are not authoritative. Verify against primary sources before coding: `dotnet/diagnostics` docs (IPC protocol, `.nettrace` format), the runtime event manifest (`ClrEtwAll.man` in `dotnet/runtime`), and the source of `dotnet-gcdump`, `dotnet-counters`, TraceEvent.
3. Every parser gets golden-file tests using recorded real streams in `testdata/`.
4. Never crash on unknown input: skip it and count it in self-telemetry.
5. Version every wire protocol and file format from the first commit.
6. Use metric and event names from `docs/collector-dotnet.md` §4 exactly.
7. Privacy: never capture or output string contents or field values from heaps unless explicitly opted in.
8. Keep the reference scenario (`docs/architecture.md` §8, `samples/LeakyOrderService`) working end to end.
9. Timestamps are UTC with nanosecond precision everywhere.

## Tech stack

Rust (tokio, memmap2, bytemuck/zerocopy, duckdb). Cargo workspace with crates listed in `docs/collector-dotnet.md` §7. Sample apps in `samples/` target .NET 10.

## Layout

- `Cargo.toml` — virtual workspace: shared package metadata, lints, and internal crate paths (`[workspace.dependencies]`). Crates inherit with `x.workspace = true`.
- `crates/<name>/` — one crate per component. Libraries keep logic; binaries (`wolf-host`, later the CLI and MCP server) stay thin.
- `crates/wolf-host/web/` — the `watch` dashboard's Angular source (ECharts). The built bundle lands in `crates/wolf-host/src/web/app/` and is embedded into the binary and committed; rebuild it with `npm run build` there after any UI change (see its README).
- Add a crate only when a roadmap task needs it (planned: rules, MCP). Add new dependencies to the crate that uses them, not ahead of time.
- `samples/` — .NET 10 test apps (`Samples.slnx`); see `samples/README.md` for each app's expected memory shape.
- `testdata/` — recorded golden files (`ipc/` IPC responses, `nettrace/` EventPipe streams with their `.expected.txt`). Record with the crate's `examples/record_*`; check recordings for user names, paths and secrets before committing (every `.nettrace` contains the target's command line).
- `tools/TraceCheck/` — C# tool (TraceEvent) that writes the expected files for a `.nettrace` recording: events (`<name>.expected.txt`, for `wolf-nettrace`): `dotnet run --project tools/TraceCheck -- <in.nettrace> <out.expected.txt>`; GCs (`<name>.gc.expected.txt`, for `wolf-dotnet`): `dotnet run --project tools/TraceCheck -- gc <in.nettrace> <out.gc.expected.txt>`. Run manually, not in CI.
- `.github/workflows/ci.yml` — fmt, clippy, build, test on Linux and Windows.
- Task status lives in `docs/roadmap.md` (✅ prefix on the task ID).

## Commands

- Build: `cargo build --workspace`
- Test: `cargo test --workspace`
- Lint: `cargo clippy --workspace -- -D warnings` and `cargo fmt --check`
