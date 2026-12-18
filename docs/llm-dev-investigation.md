# Investigation — Mr. Wolf as an LLM tool for local development

**Goal:** find how to change the product so it is genuinely useful for an LLM (agent)
during local development — and validate the assumptions those changes rest on.

**Scope:** local development only. Remote profiling is shelved. The LLM agent is the
primary user; the dashboard is secondary.

## Decisions

- 2026-12-13 — **Dominator tree is not first-release.** Retained size is global by
  definition (needs the whole tree), but the agent's funnel rarely asks "who holds the
  most overall" — `diff` names the suspect type, then the answer is the retention
  *path*. So: reverse CSR is the only mandatory derived product (foundation of all
  path queries); `path` runs as sampled reverse BFS over a few dozen suspect instances
  and returns aggregated holders ("95% via PriceFeed.PriceChanged"); `dominators` +
  retained sizes become lazy/on-demand (computed on first request, cached into the
  sidecar), post-first-release.
- 2026-12-13 — **Dominators for bloat: confirmed lazy.** Their unique value is the
  global holder-discovery ranking ("which single object retains the most"); "what's
  big" is covered by type aggregates and "who holds it" by sampled paths. The tree is
  built once per snapshot, on first `dominators` request.
- 2026-12-13 — **Object contents only via dump-ingest, optional, post-first-release.**
  The main value is duplicate detection (strings/arrays — the classic top bloat
  finding). EventPipe bulk events carry no object payload, and reading live process
  memory would stretch the dump-GC pause — so contents come from the dump path (the
  memory image already has everything), stored in a separate privacy-flagged section,
  off by default (as the format spec anticipated). Live capture stays content-free.
- 2026-12-13 — **Dump-ingest shape: C# tool + spool as the common IR.** A C# utility
  (CLRMD — mature, Microsoft-maintained; DAC from Rust would mean hand-maintained
  versioned COM bindings, not worth it) walks the dump and emits the existing spool
  format (tools/TraceCheck is the precedent for C# helpers). The Rust
  `build_briefcase` stays the single writer of `.briefcase`; both capture paths
  converge on the spool. No concurrency concern: briefcases are write-once files,
  each capture path produces its own.
- 2026-12-17 — **Checksums are not first-release.** Remove the whole-file checksum
  footer and its verification from `open`: scanning gigabytes defeats lazy mmap
  access, while local snapshots are reproducible artifacts. Rely on atomic
  `.tmp`+rename writes and strict structural validation (section bounds/counts, CSR
  offsets, object/type indexes, sorted addresses and overflow records, string
  tables). An optional integrity section and explicit `verify` command can return
  later for archival or transferred snapshots.

## Situation classifier — facts

The `situation` report's first job is **classifying** the memory problem from
telemetry alone, before any snapshot. All math is plain SQL over the existing
`points`/`events` tables (DuckDB aggregates); Rust only holds thresholds.

**Inputs (already stored):** per-generation heap size after each GC, GC committed,
allocation rate, GC counts/pauses/reasons, working set / private bytes
(`points(series_id, ts_utc_ns, value)` + `series(metric, labels)`).

**Derived signals:**

- **gen2 floor** — heap size right after each gen2 GC (points are already emitted at
  GC end; fallback: `min(value)` per `time_bucket`). The only no-snapshot view of
  "what survives long-term".
- **slope** — least-squares trend over a sliding window:
  `slope = Σ(xᵢ−x̄)(yᵢ−ȳ) / Σ(xᵢ−x̄)²` = `regr_slope(y, x)`. Numerator = "points
  voting for/against an upward trend", denominator = time spread. Outlier-robust
  variant: regress over per-subwindow **medians** (a median tolerates up to 50%
  corrupted points).
- **standard error** — how wrong the slope may be:
  `SE = sqrt(Σ rᵢ²/(n−2)) / sqrt(Σ(xᵢ−x̄)²)` where rᵢ are residuals; equivalently
  `sqrt((Syy − slope·Sxy)/(n−2)) / sqrt(Sxx)` via `regr_sxx/syy/sxy`. Longer windows
  shrink SE through the denominator — that's why observation time raises confidence.
- **signal/noise** = `slope / SE` (the t-statistic of the slope). Thresholds: <2
  noise, 2–5 weak, >5 strong.
- **plateau** — slope of the second half of the window vs. the first (`FILTER (WHERE
  ts < t_mid)`); second half within noise → plateau (cache filled), not a leak.
- **divergence** — `slope(working_set) − slope(gc_heap)`; large = growth is native.
- **committed−used gap** — `slope(committed) − slope(heap_used)`; widening =
  fragmentation suspect.

**Classification order (cheap checks first, each eliminates a class):**

1. working set grows, GC heap flat → **native** (stop; snapshot won't help).
2. gen2 floor rises, no plateau → **retention-leak suspect** → alloc sampling names
   suspect types → snapshot trigger → `path` confirms retention.
3. floor flat, high alloc rate / gen0 (or LOH) churn → **churn** → alloc sampling is
   the whole answer; no snapshot.
4. committed−used gap widens → **fragmentation suspect** → light snapshot (free
   blocks, pinned roots), no deep graph.
5. floor plateaus → **healthy / cache**; keep watching.
6. step-wise growth + finalizable types + finalizer-queue roots (snapshot) →
   **finalization**, not retention. Telemetry can only suspect this class; the
   snapshot confirms (finalizable flag, root kind).

Full object-graph analysis (dominators/path) is reached by **one class out of six**.

**Confidence is evidence, not a probability model.** Score from three sources:
signal strength (`slope/SE`), observation quantity (GC cycles in window), agreement
of independent signals (floor ↑, WS follows heap, no plateau). high = signal>5 and
≥20 GCs and ≥2 agreeing signals. The report ships structured `evidence` (with
numbers) and `missing` (what would raise confidence — e.g. "observe 30 more
minutes", "enable alloc sampling"), so the agent sees *why* and *what next*.

## First-release scope

What ships in the classifier branches (right of `situation`), and what is deferred.

**In scope:**

- **Situation classifier** — windowed statistics over stored series (floor, slope/SE,
  plateau, divergence, committed−used gap), evidence-structured output.
- **Allocation sampling** (`GCAllocationTick`) — suspect naming without snapshots:
  per-type allocation rates, churn attribution. Serves churn and leak-suspect
  branches.
- **Triggered snapshot** — capture on classifier trigger (never on schedule), then:
  `types`, `diff` (per-type aggregates between snapshots), sampled `path`
  (reverse BFS over a few dozen instances, aggregated holders answer).
- **Light snapshot analyses** — fragmentation geometry (free blocks, pinned roots),
  finalizable-type growth + finalizer-queue roots. No deep graph needed.
- **Native verdict** — divergence signal only ("not managed, go native"), honest
  dead end with evidence.

**Deferred (post-first-release):**

- Dominator tree + retained sizes (lazy, on first `dominators` request).
- Dump-ingest (C#/CLRMD → spool) and with it object contents / duplicate detection.
- ETW transport, in-process mode, reverse diagnostic ports.

---

# Theory base — modern memory profilers

What today's profilers can do, how they work inside, and how users actually use them —
grouped by the memory issues they diagnose.

## 1. Retention leaks ("managed leaks")

**The issue.** Objects stay reachable from a GC root after the code stopped needing
them: event subscriptions never removed, static collections, caches without eviction,
captured closures. The GC works correctly — the leak is in the object graph's shape.
Symptoms: slow steady growth of gen2/LOH, surviving every collection.

**How detection works under the hood.** The core artifact is the **heap snapshot**: an
enumeration of every live object with its type, size, and outgoing references, plus the
GC roots. Two capture mechanisms dominate:

- **Cooperative heap walk** (dotnet-gcdump, JProfiler, YourKit): the tool induces a full
  GC; while the app is suspended, the runtime walks the heap and streams bulk
  node/edge/root events to the collector. Accurate, self-describing, but pauses the app.
- **Process dump + offline reconstruction** (`dotnet-dump`→CLRMD, JVM HPROF→MAT,
  core dumps): the OS-level memory image is parsed offline; the analyzer rebuilds the
  object graph using runtime metadata. No app cooperation needed (works on a crashed or
  production process), but files are huge and parsing is expensive.

Analysis is then graph algorithms, common to all tools:

- **Dominator tree** (Lengauer–Tarjan, near-linear): object A dominates B if every path
  from roots to B passes through A. This compresses millions of objects into a tree
  where each node's **retained size** = memory freed if that single object became
  unreachable. The top dominators are almost always the answer to "what's eating
  memory".
- **Path to GC roots**: BFS on the reversed reference graph from a suspect object back
  to any root; the chain explains *why* it survives.
- **Type aggregates**: counts and bytes per type; the histogram diff between two
  snapshots is the standard "what grew" view.
- **Cross-snapshot diff**: object identity across snapshots is heuristic (addresses
  change every GC), so tools compare per-type aggregates, or track objects within one
  session (dotMemory: "new objects", "survived", "collected" between two snapshots of
  the same run).

**Tools.** dotMemory (snapshot diff, Group-by-Dominators, retention paths, instance
inspection; imports dumps), Eclipse MAT (dominator tree, Leak Suspects report, histogram
diff, path to GC roots, OQL query language), PerfView (heap snapshot + diff, GCStats),
Visual Studio Memory Usage (snapshot diff while debugging), JProfiler/YourKit (heap
walker, biggest objects), CLRMD (scriptable, the .NET library others are built on).

**Notable automation prior art:**

- **JetBrains dotMemory Unit** — memory assertions in unit tests: run a scenario, force
  GC, assert "no objects of type X survive" or "memory grew less than N". The closest
  existing thing to memory regression testing, but it runs *inside* the test process
  via a profiler API, is .NET-test-framework-bound, and is little known.
- **JFR Old Object Sample** (JDK) — always-on leak detection *without* heap dumps: the
  JVM samples a bounded set of old surviving objects with their allocation stacks and
  timestamps; the longer an object lives, the more likely it's sampled. JMC renders
  "leak suspects" from continuous flight recordings. Closest existing thing to our
  "telemetry-first" idea — proves leak *suspects* can be named without snapshots.

**How users use it.** Overwhelmingly *reactive*: production grows → someone captures a
dump → an expert spends hours in MAT/dotMemory → finds the static/event handler → fix.
The capture is usually the easy part; the analysis requires knowing dominators, and the
tool assumes a human expert at a GUI.

## 2. Allocation churn and GC pressure

**The issue.** No leak — but the allocation rate forces constant gen0 collections, LOH
churn forces gen2 GCs, pauses and CPU overhead follow. Typical causes: string
concatenation in loops, boxing, per-request buffers, LINQ allocations, large arrays
just over the 85 KB LOH threshold.

**How detection works.**

- **Allocation event sampling**: .NET `GCAllocationTick` fires roughly every 100 KB
  allocated, carrying the type and (with stack collection) the call stack; JFR's
  `ObjectAllocationSample` / TLAB events are the JVM equivalent. Sampling keeps overhead
  at a few percent while statistically identifying hot allocation sites.
- **Instrumentation**: JProfiler/YourKit/doTrace can record *every* allocation via
  bytecode weaving or profiler APIs — complete, but 10–50× overhead; dev-only.
- **Derived counters**: allocation rate (bytes/s), gen0 collections/s, % time in GC,
  LOH size vs. gen2 — cheap EventCounters/JMX signals that quantify pressure without
  attribution.
- **Traffic views**: dotMemory's "Memory Traffic" compares what was allocated vs. what
  was collected between snapshots — types with high allocation and low survival are the
  churn to optimize.

**How users use it.** Dev-loop work: notice high GC% or gen0 rate → capture allocation
stacks → find the hot method → pool/reuse/restructure → re-measure. The tools are
adequate here; the pain is that it's manual and rarely done *before* the code merges.

## 3. Native and unmanaged leaks

**The issue.** Memory allocated outside the GC heap never returns: native libraries,
interop (COM RCWs, P/Invoke buffers), `unsafe` code, unmanaged resources wrapped in
managed objects without timely `Dispose`. In a .NET process the managed heap can be
flat while private bytes grow — the classic "leak that memory profilers don't see".

**How detection works.**

- **Native leak detectors** track every allocation/deallocation: Valgrind memcheck
  (binary translation; reports "definitely lost" blocks with stacks at exit),
  AddressSanitizer/LeakSanitizer (compile-time instrumentation + shadow memory),
  heaptrack (LD_PRELOAD interposition + stack unwinding; shows never-freed allocations
  by stack), UMDH/ETW heap tracing on Windows.
- **The .NET-specific gap**: these tools see the native side but know nothing about
  managed wrappers; managed tools see `GC.GetGCMemoryInfo` but not native call stacks.
  What exists everywhere is only the *attribution signal*: managed heap size vs. process
  private bytes / working set. When they diverge, the leak is native — then you switch
  toolchains entirely.

**How users use it.** The divergence check first (this is exactly what our NativeLeak
sample demonstrates), then a separate native toolchain — a different world, rarely part
of the same workflow, and almost never automated.

## 4. Fragmentation and pinning

**The issue.** Free space scattered across segments (LOH doesn't compact by default) or
pinned objects blocking compaction: committed size stays high and grows relative to
live data; `OutOfMemoryException` possible with memory technically free.

**How detection works.** Snapshot/dump inspection of *free* objects and segment layout
(SOS `!dumpheap`, CLRMD's free-space enumeration, PerfView GCStats fragmentation
numbers), pinned object counts at GC time (EventPipe pinned-object events), committed
vs. in-use comparison. Mostly expert manual analysis; no tool has a good first-class
"fragmentation report".

## 5. Finalization problems

**The issue.** Finalizable objects survive at least one extra GC (memory lingers); a
blocked or slow finalizer thread grows the finalizer queue unboundedly — memory climbs
and handles/resources exhaust. Often misdiagnosed as a retention leak.

**How detection works.** Counting finalizable types in snapshots, inspecting the
finalizer queue (SOS `!finalizequeue`, PerfView finalization events), checking the
finalizer thread's stack in a dump. Niche, expert-only, but cheap to detect
automatically: type flags + queue length + thread state are all observable.

## 6. Bloat (over-retention without growth)

**The issue.** Memory is simply higher than it should be, stable: oversized caches,
duplicate strings, sparse collections, boxed primitives, `List<T>` capacity waste. No
leak to chase — the question is "what would shrinking buy and where".

**How detection works.** Single-snapshot analysis: top dominators by retained size,
duplicate string/array detection (MAT and dotMemory have this), per-type byte totals,
empty-collection overhead views. No diff needed. Rarely done systematically because it
requires the same expert + GUI session as leak hunting.

## Mechanisms, summarized

| Mechanism | What it gives | Cost | Blind spot |
|---|---|---|---|
| Counters (EventCounters, JMX) | rates, sizes, pause % | negligible | no types, no attribution |
| Event streams (EventPipe, JFR) | GC lifecycle, alloc sampling + stacks | low–moderate | sampled, no retention |
| Cooperative snapshot (gcdump) | full object graph | app pause | pause cost, needs live cooperative process |
| Process dump (CLRMD, HPROF) | full graph, post-mortem | disk + parse time | huge files, expert analysis |
| Instrumentation (profiler APIs) | every allocation, exact | 10–50× | dev-only |
| Native trackers (ASan, heaptrack, memcheck) | native leaks by stack | moderate–high | managed side invisible |

## Capability table (representative tools)

| Tool | Live counters | Alloc stacks | Snapshot diff | Dominators/paths | Native | Automatable |
|---|---|---|---|---|---|---|
| dotnet-counters | ✓ | – | – | – | – | CLI only |
| PerfView | ✓ | ✓ | ✓ | ✓ | partial | CLI, expert |
| dotMemory | ✓ | ✓ | ✓ | ✓ | total only | GUI; dotMemory Unit for tests |
| Visual Studio | ✓ | ✓ | ✓ | partial | mixed view | no |
| MAT | – | – | ✓ | ✓ | – | OQL scripts, expert |
| JProfiler/YourKit | ✓ | ✓ | ✓ | ✓ | partial | limited |
| JFR + JMC | ✓ | ✓ | – | – | – | recordings parseable; Old Object Sample |
| OTel/Grafana | ✓ | – | – | – | – | alerting, no forensics |

## How users actually use profilers today (workflows)

1. **Reactive forensics** (dominant): incident → dump capture → expert at a GUI. Hours
   to days; depends on a person who knows dominator analysis.
2. **Dev-loop profiling** (occasional): run under profiler, two snapshots around a
   scenario, diff by hand. Powerful but manual; rarely repeated, never systematic.
3. **Continuous monitoring** (increasing): counters to dashboards, alerts on growth.
   Symptoms only — the alert still ends with workflow 1.
4. **Automated memory testing** (rare): dotMemory Unit assertions, custom JFR-based
   checks. Great fit for regression prevention; almost nobody does it.

## Observations for our investigation

- The tools are strong at *capture* and *single-expert analysis*; they are weak at
  *automation*, *repetition*, and *machine consumption*. Every workflow above ends at a
  human expert's eyes.
- Leak *suspect naming without snapshots* has proof of existence (JFR Old Object
  Sample; .NET alloc sampling + gen deltas) — our telemetry-first hierarchy is
  validated direction, not a fantasy.
- dotMemory Unit proves memory assertions in a dev loop work — but it's in-process,
  framework-bound, and produces pass/fail, not explanations. The explanation (path to
  root, what changed) is the missing piece an LLM could consume and act on.
- Native-vs-managed attribution is underserved *everywhere*; even a crude divergence
  signal (managed heap vs. private bytes over time) is already useful and cheap.
