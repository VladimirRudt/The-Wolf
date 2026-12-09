# Review plan — Mr. Wolf v1

The first working version of the profiler exists end to end: attach over the .NET
diagnostics socket, stream EventPipe telemetry, sample OS memory, store everything in a
single DuckDB file, serve a live dashboard, and (in progress) snapshots, analysis and
MCP. Before building further on it, we review each subsystem and the decisions baked
into it, one step at a time.

The old `architecture.md`, `roadmap.md` and `CLAUDE.md` were removed on purpose: the
review should check the code against primary sources and observed behavior, not against
documents that may be stale. What the review confirms will be written back into fresh
docs.

## Method

For every step below:

1. **State the decision** — what the subsystem chose to do (protocol, format, threading
   model, limits), from the code itself.
2. **Verify against primary sources** — dotnet/diagnostics docs and runtime manifests for
   the collector; DuckDB behavior for storage; OS APIs for process sampling. Anything
   taken from memory gets re-checked, per the note in `collector-dotnet.md`.
3. **Exercise it** — run the subsystem against the samples (`samples/LeakyOrderService`,
   `LohChurn`, `NativeLeak`, `SteadyAllocator`) or the golden streams in `testdata/`.
4. **Record findings** — for each step we keep: confirmed decisions, issues found (with
   severity), and open questions. Findings go into a short per-step note; the plan's
   status column gets updated as we go.

Severity scale for findings: **blocker** (wrong data / crash / protocol violation),
**risk** (works now, breaks under plausible conditions), **cleanup** (dead code, stale
comments, naming), **question** (decision to revisit).

## Steps

Order follows the data pipeline, so each step builds on verified foundations.

### Step 0 — Workspace and dangling references
- `Cargo.toml`: edition 2024 / rust-version 1.85, release profile (`lto = "fat"`,
  `codegen-units = 1`), workspace lints (`unwrap_used`, `unsafe_op_in_unsafe_fn`).
- Check that removal of `architecture.md` / `roadmap.md` left no broken references:
  `collector-dotnet.md` and `scalability-notes.md` cite `architecture.md` sections
  (§3, §3.1, §4.1, D13–D15) — decide per citation whether to rewrite, inline, or keep
  as historical context.
- Verify `cargo build`, `cargo clippy --workspace --all-targets`, `cargo test` are green
  as the review baseline.

### Step 1 — wolf-contract
- The shared data model: targets (`pid:<pid>.<start>@<host>` identity), series, points,
  events, commands.
- Versioning of wire/file formats "from day one" — is the version field actually
  present and checked everywhere it is promised?
- Are the types collector-agnostic as claimed, or have .NET-isms leaked in?

### Step 2 — wolf-ipc
- Diagnostics socket client: discovery (Linux/macOS socket name with start-time key,
  Windows named pipe), the 20-byte IPC header, message layouts, ProcessInfo3 → 2 → 1
  fallback, error handling (`0xFFFF` + HRESULT, connection closes after error).
- Verify layouts against the dotnet/diagnostics IPC protocol doc — the spec itself
  warns some values were from memory.
- Attach/detach lifecycle, stale socket handling, runtime-cookie semantics.

### Step 3 — wolf-nettrace
- `.nettrace` (EventPipe stream) parser: block/event layout, sequence-point handling,
  V6 payload compression (if implemented), sequence-gap counting after drops.
- Golden streams in `testdata/nettrace/` — coverage of GC, EventCounters, error paths;
  check tests actually decode real recorded streams, not only synthetic ones.

### Step 4 — wolf-dotnet
- GC event correlation (GCStart/End pairing across generations, reasons, heaps),
  EventCounters decoding, catalogue mapping (event id → series).
- Provider/keyword/level combinations requested at session start — verify against
  `ClrEtwAll.man` in dotnet/runtime.
- What is dropped vs. counted when unknown events arrive.

### Step 5 — wolf-process
- OS memory sampling: Linux `/proc`, Windows API. Units and which counters map to which
  series; sampling cadence; failure modes (process exits mid-read, permissions).

### Step 6 — wolf-storage
- The `Storage` trait, single-file `storage.duckdb` layout (`targets`, `series`,
  `points`, `events`), batched writes, read-only `QueryStore` ATTACH path after host
  stop.
- Confirm the no-retention decision is a stated trade-off, not an accident; check file
  growth behavior on a long session.
- Schema versioning / migration story.

### Step 7 — wolf-host
- The threading model: session thread per target, one process sampler, one DB writer,
  bounded channel backpressure, drain-on-shutdown (the design summarized in
  `scalability-notes.md`).
- Check the wiring in `host.rs` matches that description; look for hidden shared state.
- CLI (`mrwolf`) and the `watch` dashboard: attach-at-runtime, command console,
  snapshot-file analyses. Rebuild instructions for the web UI still accurate.

### Step 8 — wolf-briefcase
- Heap snapshot file format vs. its spec (`docs/briefcase-format.md`): header/section
  table, 8-byte alignment, CSR graph, write-once, checksum footer.
- mmap-based read path; behavior when the snapshot is larger than RAM.
- Capture path: how `heap_snapshot` command output becomes a `.briefcase` (ties into
  wolf-dotnet / gcdump).

### Step 9 — wolf-analysis + wolf-mcp
- The pre-computed answers ("what happened and why") the README promises the LLM gets:
  `situation`, `allocs`, `series`, `markers`, `types`, `dominators`, `diff`, `path`,
  `analyze`.
- Output sizing/bounds — answers must stay small by design; check truncation and
  summary logic.
- MCP server: tool surface, error reporting, versioning.

### Step 10 — Cross-cutting
- Samples and testdata: does each sample exhibit the behavior its README claims; is
  testdata still decodable after parser changes.
- Docs consistency after review: rewrite `architecture.md` from confirmed decisions
  (or decide the project doesn't need it).
- CI in `.github/` — what's covered vs. what we ran manually during review.

## Status

| Step | Subsystem | Status | Findings |
|------|-----------|--------|----------|
| 0 | Workspace / docs refs | pending | |
| 1 | wolf-contract | pending | |
| 2 | wolf-ipc | pending | |
| 3 | wolf-nettrace | pending | |
| 4 | wolf-dotnet | pending | |
| 5 | wolf-process | pending | |
| 6 | wolf-storage | pending | |
| 7 | wolf-host | pending | |
| 8 | wolf-briefcase | pending | |
| 9 | wolf-analysis + wolf-mcp | pending | |
| 10 | Cross-cutting | pending | |
