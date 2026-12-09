# Review progress — findings and notes per step

Living document that tracks what each review step found. `docs/review-plan.md` stays
the stable plan; this file is the working log.

## Step 0 — environment note

`cargo build/test` on this machine fails under Git Bash: Git's `/usr/bin/link.exe` (GNU
coreutils) shadows the MSVC linker, and vcvars64's `LIB` misses the Windows SDK `um\x64`
dir. Workaround: `target/cargo-env.bat` (vcvars64 + LIB/INCLUDE fix), run e.g.
`cmd //c "target\cargo-env.bat cargo test -p wolf-contract"`. INSTALL.md implies plain
`cargo build` works — on Windows that means a VS developer prompt / PowerShell, not Git
Bash. Candidate for INSTALL.md clarification.

## Step 1 — wolf-contract — done (2026-12-09)

Baseline: `cargo test -p wolf-contract` 22/22 pass; `cargo clippy -p wolf-contract
--all-targets -- -D warnings` clean.

Confirmed decisions: TargetId `pid:<pid>.<start>@<host>` (strict parse, reused-PID
handled, built from OS start time at `wolf-host/src/attach.rs:114`); series identity via
hand-rolled FNV-1a (checked against reference vectors, golden-value test pins the id);
`Point` = 24 bytes, `Copy`, zero allocations; forward compatibility (unknown fields
ignored, unknown units → `Unit::Other`, both tested); collector-agnostic (no .NET
semantics in the types, only strings).

Findings:

- **risk — `SCHEMA_VERSION` unused**: `wolf_contract::SCHEMA_VERSION` (lib.rs:25) is not
  referenced anywhere; wolf-storage has its own unrelated `SCHEMA_VERSION = 3`
  (duckdb.rs:83). Decide when a wire envelope appears (wolf-mcp): carry it there or drop
  the constant. Don't keep two independent "schema versions" drifting apart.
- **cleanup — stale doc references**: doc comments cite `docs/architecture.md` §3.2–3.6
  (lib.rs:3, telemetry.rs:131/140, command.rs:6/21/58), which was deleted; test name
  `event_matches_architecture_example` also refers to it. Fix when docs are rewritten
  (Step 10) or make the comments self-contained.
- **question — unit coverage**: only five known units (bytes, bytes/s, percent, count,
  ms); `Unit::Other` covers gaps but known units are what analysis can rely on. Revisit
  in Step 4 with the wolf-dotnet catalogue.

### OpenTelemetry comparison

How the contract maps to OTel: TargetId ≈ resource attributes (`process.pid`,
`process.start_time`, `host.name` — OTel also uses start time to disambiguate reused
PIDs); SeriesDescriptor ≈ metric stream identity (our FNV hash is a Prometheus-style
stable series key); Point ≈ NumberDataPoint (`time_unix_nano` + `as_double`, same
timestamp basis); Event ≈ LogRecord; our unit strings map 1:1 to UCUM (`bytes`→`By`).

Metric names: the stable [.NET CLR semconv](https://opentelemetry.io/docs/specs/semconv/runtime/dotnet-metrics/)
uses e.g. `dotnet.gc.last_collection.heap.size` with attribute `dotnet.gc.heap.generation`
(gen0/gen1/gen2/loh/poh); ours is `dotnet.gc.heap.size` with label `generation` — close,
not identical. Note the semconv metrics come from the `System.Runtime` Meter API (.NET 9+,
`System.Diagnostics.Metrics`) while we read EventCounters over EventPipe; OTel itself has
an [EventCounters instrumentation](https://www.nuget.org/packages/OpenTelemetry.Instrumentation.EventCounters/) (alpha) for that bridge.

Genuine divergences: OTel carries instrument semantics (Counter/UpDownCounter/Gauge,
monotonicity, temporality); our `Point` is just `f64` and counter-vs-gauge lives
implicitly in the wolf-dotnet catalogue — weakest spot, matters for rate/diff analysis.
No histograms (fine today, allocation sampling may want them later).

**Decision**: keep the internal contract (no OTLP/protobuf — no network hop exists, the
hot-path Point is allocation-free, our contract's real interface is the DuckDB schema).
Take from OTel instead: (1) align metric names/units with semconv where ours overlap —
checklist item for Step 4; (2) add counter/gauge kind to the catalogue; (3) if interop
ever appears, add a thin exporter crate over `QueryStore` — the shape compatibility
makes that a translation, not a redesign.

Follow-ups now assigned to Step 4: verify semconv name alignment and UCUM mapping when
reviewing the wolf-dotnet catalogue.
