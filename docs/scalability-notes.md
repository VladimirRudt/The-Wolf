# Scalability notes — one writer today, sharding deferred

> Working notes on the `wolf-host`/`wolf-storage` shape. The normative design lives in
> `docs/architecture.md` (§4.1, D13, D14); this file collects the reasoning, the industry
> references, and the scale-out design we deliberately did *not* build yet.

## The question

The original host was built for education: a TPL-Dataflow-style block graph with four
shards, each a mapper block → writer block pair over its own `shard-NN/` directory, plus
drop-file retention with downsampling into `longterm.duckdb`. That design answers scale
questions the project does not have: the workload is a local tool watching a handful of
processes at ~30 series × 1 Hz per target (~2.6M points/day per target), and a single
batched DuckDB writer is orders of magnitude above that. So the sharding, the block
framework and the retention machinery were removed.

## What we have now (D13/D14/D15)

```
session thread per target ─┐
process sampler thread ────┼─► bounded sync_channel ─► writer thread ─► storage.duckdb
self-telemetry ────────────┘     (backpressure point)   (single writer, batched flush)
```

1. **One writer thread, one store file.** Everything — targets, series, points, events —
   lands in `storage.duckdb`; comparing profiling sessions is a plain query.
2. **Session threads own their mapping.** One thread per target: decode, map to
   points/events, emit lifecycle events. No shared target table, no routing slots.
3. **Bounded queue = backpressure.** A full writer queue blocks the producers; the
   pipe fills, the runtime drops, the parser counts the sequence gaps (D13).
4. **No retention.** Nothing ever runs `DELETE`; the write path never contends with
   maintenance. DuckDB files never shrink, but with no deletion the size is just the
   data. For a local tool, disk is reclaimed by deleting the file.
5. **Reads while the host runs go through the writer** (`StoreOp::Query`); after the
   host stops, `QueryStore` ATTACHes the file read-only.

Blocks and TPL-Dataflow vocabulary are gone; each subsystem is a named thread with a
`recv_timeout` loop, and the wiring in `host.rs` is the only place that knows the shape.

## What the literature/industry says (unchanged)

- **SEDA** (Welsh, Culler, Brewer, 2001 — [paper](https://www.mdw.la/papers/seda-sosp01.pdf)):
  decompose into *stages connected by bounded queues*; overload must be visible at
  enqueue time (backpressure / load shedding at ingress).
- **OpenTelemetry Collector** ([architecture](https://signoz.io/blog/opentelemetry-architecture/)):
  `receivers → processors → exporters` pipelines; batching and memory limiting are their
  own stages; scale-out is horizontal (agent → gateway), never one giant collector.
- **Vector** ([buffering/backpressure](https://docs.datadoghq.com/observability_pipelines/scaling_and_performance/buffering_and_backpressure/)):
  sources → transforms → sinks; **each sink owns its buffer**; a stalled destination
  backpressures only its own sources.
- **VictoriaMetrics vmagent** ([sharding docs](https://docs.victoriametrics.com/victoriametrics/vmagent/)):
  one agent stays simple; too many targets → shard targets across N agents by stable hash,
  optionally replicated for HA with store-side dedup.
- **Kafka/TSDB principle**: scalability = *partitioning so each partition has exactly one
  writer*, never many writers to one structure.

One-sentence summary: **scale by adding partitions and processes, not writers; keep each
stage small enough to name.** The current design keeps the second half (every stage is
named) and defers the first (one partition: the writer thread).

## Deferred: the scale-out design, if we ever need it

"The single writer" does not mean one thread for the whole system. It means **one writer
per partition, many partitions**. Our natural partition key is `target_id` — stable,
coordination-free, and all ordering requirements are per-series (hence per-target). If a
single writer ever saturates:

- **Shard by target**: N writer threads over N store files, targets placed by
  `FNV-1a(target_id) % 256` logical buckets → `% N` physical writers (Kafka-style
  over-partitioning: changing the physical count remaps whole buckets, never reshuffles
  data). The `Storage` trait (D7) is the seam: each writer owns its `Store`, the query
  layer unions the files.
- **Time-segmentation + drop-file retention** comes back with it: one file per UTC day
  per writer, retention downsamples a sealed day into `points_1m` (idempotent
  anti-join) and drops the file — no `DELETE` ever competes with inserts, and disk is
  actually reclaimed. `min` keeps the sawtooth bottoms (the leak signal,
  `docs/architecture.md` §5), `max` keeps spikes, `last` suits step series.
- **Multi-host placement**: the 256-bucket map extends to `bucket_range → host`
  assignment with replication + store-side dedup (`(series_id, ts_utc_ns)` is a natural
  idempotency key).

| Scenario | First bottleneck | Mechanism |
|---|---|---|
| Many targets, one host | CPU on parse/mapping | More writer shards; mapping already runs per target on session threads |
| One host not enough | — | Target→host hash sharding, vmagent-style; `target_id` needs no protocol change |
| Storage slower than ingestion | DuckDB write latency | *(deferred)* durable spool/WAL + tiered load shedding |
| Burst from one target (GC storm) | the writer queue | With shards: a hot target saturates one shard, others unaffected |

## Deferred / open

- **Durable spool (WAL)** between producers and the writer: spool files, ack after writer
  flush, replay on restart; tiered load shedding when full (gen0 summaries and counters
  first, lifecycle events last). Listed in roadmap Phase 5.
- **Live reads for the MCP server (P4)** while the host runs: today the writer answers
  `StoreOp::Query`; the MCP server will need its own brokered reads — e.g.
  query-through-writer or a read-replica handoff.
- **Downsampling** for long-term history: reintroduce `points_1m`-style aggregation if
  retention returns; until then nothing ages out.
- Storage-engine swap (ClickHouse/VictoriaMetrics) stays possible via the `Storage`
  trait (D7).

## Verification state

- `wolf-storage`: single-file roundtrip, reopen persistence, read-only `QueryStore`,
  the 1M-point write-path budget (`tests/store.rs`).
- `wolf-host`: session mapping + writer over an in-memory store (`tests/pipeline.rs`),
  sampler behaviour (`tests/sampler.rs`), decoder golden tests (`tests/decoder.rs`).
- Full gate green: `cargo fmt --check`, `clippy -D warnings`, `cargo test --workspace`.
