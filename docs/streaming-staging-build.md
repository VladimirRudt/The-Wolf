# Draft decision — streaming staging and briefcase build

**Status:** draft, 2026-12-18

## Decision

Replace the monolithic capture spool with a versioned directory of typed staging
files. The staging set is the common intermediate representation for both EventPipe
capture and the future C#/CLRMD dump-ingest tool. `build_briefcase` remains the only
writer of `.briefcase` files.

Objects receive dense indexes in arrival order. Address sorting is removed: graph
algorithms do not depend on object order, and preserving arrival order lets the
builder consume the node and edge streams directly without reordering CSR rows.

## Staging set

```text
capture.staging/
    manifest.json
    nodes.bin
    edges.bin
    types.bin
    roots.bin
    static_vars.bin
    dependent_handles.bin
    ccw_roots.bin
    rcws.bin
    generation_ranges.bin
```

Files use explicit little-endian record schemas. Fixed-width streams contain packed
fixed-width rows; `types.bin` and `static_vars.bin` also contain length-prefixed
UTF-8 strings. A node's index is its zero-based row number in `nodes.bin` and is not
stored as an additional field.

The manifest records:

- staging format version and source (`eventpipe` or `clrmd`);
- record schema, element size, row count, and byte length for every file;
- block-continuity results where applicable;
- capture metadata needed by the builder;
- successful completion.

After all writers are flushed and structural checks pass, the completed manifest or
a `READY` marker is created atomically. The builder rejects a staging set without
that marker. Whole-file checksums are not added; staging files are temporary,
reproducible inputs. Incomplete staging directories are removed or ignored.

## Capture

One ordered capture loop owns all staging writers. Independent concurrent writers
are not allowed because the flattened edge stream is matched to nodes by arrival
order.

On the paused path, capture only decodes events, verifies bulk-block continuity,
and performs buffered appends to the appropriate files. Address indexing, CSR
construction, root mapping, generation assignment, and other analysis run after
capture.

## Build

1. Read `nodes.bin` sequentially, assign arrival-order indexes, and build one
   `HashMap<u64, u32>` from original address to object index. Duplicate addresses
   are an error.
2. Stream object columns to their output sections. Assign generations by looking
   up addresses in the small sorted generation-range set.
3. Read `nodes.bin` and `edges.bin` together in arrival order. For each node,
   consume exactly `edge_count` raw targets, translate addresses through the hash
   map, and append live target indexes to `edge_targets`. Append dependent-handle
   edges for the node, then emit the next CSR offset.
4. Translate roots and dependent-handle keys through the same address map. Missing
   targets and roots are dropped and counted explicitly.
5. Stream all output sections through buffered writers. Patch final counts and
   section offsets before the atomic `.tmp` → `.briefcase` rename; do not assemble
   the output file in memory.

The raw node and edge streams must satisfy:

```text
sum(nodes.edge_count) == edges.row_count
```

A mismatch makes the staging set invalid. The builder must not clamp a node's edge
count or silently shift edges between objects.

Peak memory is O(N) for the compact address index, plus type metadata, generation
ranges, dependent-handle lookup data, and bounded I/O buffers. Nodes, raw edges,
output columns, and the final container are no longer held in memory together.
A fully disk-backed address index is deferred unless target workloads show that
this remaining O(N) structure is still too large.

## Address lookup

`obj_address` remains available for capture-time correlation and physical heap
analysis, but is no longer sorted. Graph algorithms use only dense object indexes.

A rare query by original address may scan `obj_address` sequentially. If repeated
address lookups become important, add a lazily built sorted `(address, object
index)` sidecar rather than sorting all objects during every build. Object identity
across snapshots is never inferred from addresses.

## Validation

Measure these independently against the current spool builder:

- target pause time;
- post-capture build time and total capture-to-briefcase time;
- peak RSS during capture and build;
- staging bytes written and total disk I/O;
- builder behavior when the address index exceeds comfortable RAM.

No pause-time improvement is assumed: buffered typed appends perform work similar
to spool appends. The expected wins are lower peak memory, simpler CSR construction,
and less end-to-end processing. Correctness tests must cover ordering, missing and
duplicate addresses, dependent handles, truncated files, block gaps, count
mismatches, and equivalent output from EventPipe and CLRMD staging inputs.

When accepted, this decision replaces the earlier "C# tool + spool as the common
IR" decision in `docs/llm-dev-investigation.md`.
