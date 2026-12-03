//! The `.briefcase` build (`docs/briefcase-format.md` §4, pass 2): reads one finished
//! capture spool and writes the memory-mappable snapshot — objects renumbered 0..N-1,
//! columns as flat arrays, the graph as CSR. Runs after the dump GC, while the target
//! is already running again; nothing here is on the paused path.
//!
//! v1 build is in-memory (a whole heap's columns in Vecs): fine for heaps up to a few
//! million objects; chunked/external processing is the documented phase-2+ optimization.
//! The file is written to `<name>.tmp`, fsynced, then atomically renamed — a crash
//! mid-build never leaves a half-written `.briefcase`.

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;

use serde_json::json;

use crate::spool::{
    SpoolDependentHandle, SpoolGenerationRange, SpoolNode, SpoolReader, SpoolRecord, SpoolRootEdge,
    SpoolType,
};

pub const MAGIC: &[u8; 8] = b"BRIEFCSE";
pub const VERSION: u32 = 1;

/// Header `flags` bit 0: the file is an analysis sidecar (`briefcase-format.md` §5),
/// not a heap snapshot. Sections 100+ instead of 1..=12.
pub const FLAG_ANALYSIS: u32 = 0x1;

// Section kinds, `briefcase-format.md` §2.3 (the snapshot) and §5 (the sidecar).
pub const SECTION_METADATA: u32 = 1;
pub const SECTION_STRING_BYTES: u32 = 2;
pub const SECTION_STRING_OFFSETS: u32 = 3;
pub const SECTION_TYPE_FLAGS: u32 = 4;
pub const SECTION_OBJ_TYPE: u32 = 5;
pub const SECTION_OBJ_SIZE: u32 = 6;
pub const SECTION_OBJ_GENERATION: u32 = 7;
pub const SECTION_OBJ_ADDRESS: u32 = 8;
pub const SECTION_EDGE_OFFSETS: u32 = 9;
pub const SECTION_EDGE_TARGETS: u32 = 10;
pub const SECTION_ROOTS: u32 = 11;
pub const SECTION_SIZE_OVERFLOW: u32 = 12;
pub const SECTION_IDOM: u32 = 100;
pub const SECTION_RETAINED_SIZE: u32 = 101;
pub const SECTION_REV_EDGE_OFFSETS: u32 = 102;
pub const SECTION_REV_EDGE_TARGETS: u32 = 103;
pub const SECTION_BFS_PARENT: u32 = 104;

/// The header counts a container carries. A sidecar mirrors its snapshot's object and
/// edge counts so readers can validate lengths; `roots`/`types` stay 0 there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContainerCounts {
    pub objects: u64,
    pub edges: u64,
    pub roots: u64,
    pub types: u64,
}

const HEADER_LEN: usize = 56; // magic + version + flags + 5 counts
const SECTION_ENTRY_LEN: usize = 24; // kind + elem_size + offset + length
const ALIGN: u64 = 8;

/// Writes one container: header, section table, 8-aligned payloads, checksum, then
/// `<out>.tmp` → fsync → atomic rename (a crash mid-write never leaves a half-written
/// file). `sections` are `(kind, elem_size, payload)` in kind order; the flags bit
/// [`FLAG_ANALYSIS`] marks an analysis sidecar. Returns the file size.
pub fn write_container(
    out: &Path,
    flags: u32,
    counts: &ContainerCounts,
    sections: &[(u32, u32, &[u8])],
) -> io::Result<u64> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&VERSION.to_le_bytes());
    bytes.extend_from_slice(&flags.to_le_bytes());
    bytes.extend_from_slice(&counts.objects.to_le_bytes());
    bytes.extend_from_slice(&counts.edges.to_le_bytes());
    bytes.extend_from_slice(&counts.roots.to_le_bytes());
    bytes.extend_from_slice(&counts.types.to_le_bytes());
    bytes.extend_from_slice(&(sections.len() as u64).to_le_bytes());

    let table_len = sections.len() * SECTION_ENTRY_LEN;
    let mut at = (HEADER_LEN + table_len) as u64;
    let mut entries: Vec<u8> = Vec::with_capacity(table_len);
    let mut payloads: Vec<u8> = Vec::new();
    for (kind, elem_size, payload) in sections {
        at = align(at);
        entries.extend_from_slice(&kind.to_le_bytes());
        entries.extend_from_slice(&elem_size.to_le_bytes());
        entries.extend_from_slice(&at.to_le_bytes());
        entries.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        let pad = (at - (HEADER_LEN + table_len) as u64 - payloads.len() as u64) as usize;
        payloads.resize(payloads.len() + pad, 0);
        payloads.extend_from_slice(payload);
        at += payload.len() as u64;
    }
    bytes.extend_from_slice(&entries);
    bytes.extend_from_slice(&payloads);
    let checksum = xxhash_rust::xxh3::xxh3_64(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());

    write_file(out, &bytes)?;
    Ok(bytes.len() as u64)
}

// `RootEntry.kind` (§2.3). The raw `GCRootKind` → this mapping is defined here.
pub const ROOT_STACK: u8 = 0;
pub const ROOT_HANDLE: u8 = 1;
pub const ROOT_FINALIZER: u8 = 2;
pub const ROOT_STATIC: u8 = 3;
pub const ROOT_OTHER: u8 = 4;

// `type_flags` (§2.3), mapped from the raw `TypeFlagsMap` bits the dump carries
// (`wolf-dotnet::heap_dump`: 0x2 Finalizable, 0x8 Array).
const BRIEFCASE_TYPE_ARRAY: u32 = 0x1;
const BRIEFCASE_TYPE_STRING: u32 = 0x2;
const BRIEFCASE_TYPE_FINALIZABLE: u32 = 0x4;
const RAW_TYPE_FINALIZABLE: u32 = 0x2;
const RAW_TYPE_ARRAY: u32 = 0x8;

const GENERATION_UNKNOWN: u8 = 255;
/// `obj_size` sentinel: the real size sits in the `size_overflow` section.
const SIZE_OVERFLOW: u32 = u32::MAX;

/// Who/what/why for the metadata section; the caller knows, the spool doesn't.
#[derive(Debug, Clone)]
pub struct BuildInfo {
    /// `pid:<pid>.<start>@<host>`, like every collector derives it.
    pub target_id: String,
    pub pid: u32,
    pub host: String,
    /// Capture moment, UTC nanoseconds since the epoch.
    pub captured_ns: i64,
    /// The induced dump GC's number.
    pub gc_number: u32,
    /// What the snapshot cost the app.
    pub pause_ns: i64,
    pub runtime_version: Option<String>,
    pub reason: String,
    pub command_id: Option<String>,
    /// Version of the collector that captured the heap.
    pub collector_version: String,
}

/// What the build produced — the header counts plus the losses (reported, not hidden).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildStats {
    pub objects: u64,
    pub edges: u64,
    pub roots: u64,
    pub types: u64,
    /// Edges whose target address is not in the snapshot, and dependent-handle edges
    /// whose key or value is not (§4: dropped and counted).
    pub dropped_edges: u64,
    /// Roots whose address is not in the snapshot (dropped).
    pub dropped_roots: u64,
    /// Objects whose type id no `BulkType` event named; they get a placeholder type.
    pub unknown_type_objects: u64,
    /// Sum of shallow sizes — the heap size the snapshot saw.
    pub heap_bytes: u64,
    /// Final file size in bytes.
    pub bytes: u64,
}

/// `<host>_<pid>_<UTC YYYY-MM-DDTHH-MM-SS>.briefcase` (§4).
pub fn briefcase_file_name(host: &str, pid: u32, captured_ns: i64) -> String {
    format!("{host}_{pid}_{}.briefcase", utc_stamp(captured_ns))
}

/// Builds the `.briefcase` for one spool at `out` (via `<out>.tmp` + rename). Fails on
/// a structurally inconsistent spool (a truncated one reads as corrupt, not empty);
/// unreadable-but-skippable input was already dealt with at capture time.
pub fn build_briefcase(spool_path: &Path, out: &Path, info: &BuildInfo) -> io::Result<BuildStats> {
    let raw = read_spool(spool_path)?;
    let (mut stats, sections) = assemble(&raw, info);
    let sections: Vec<(u32, u32, &[u8])> = sections
        .iter()
        .map(|(kind, elem_size, payload)| (*kind, *elem_size, payload.as_slice()))
        .collect();
    stats.bytes = write_container(
        out,
        0,
        &ContainerCounts {
            objects: stats.objects,
            edges: stats.edges,
            roots: stats.roots,
            types: stats.types,
        },
        &sections,
    )?;
    Ok(stats)
}

/// Pass 2's raw material: the spool, read whole.
#[derive(Default)]
struct Raw {
    types: Vec<SpoolType>,
    /// Arrival order; edges are matched to nodes by arrival order, per §4.
    nodes: Vec<SpoolNode>,
    edge_targets: Vec<u64>,
    root_edges: Vec<SpoolRootEdge>,
    dependent_handles: Vec<SpoolDependentHandle>,
    /// StaticVar roots, flattened to the same shape as root edges.
    static_roots: Vec<SpoolRootEdge>,
    ccw_roots: Vec<SpoolRootEdge>,
    rcw_count: u64,
    generation_ranges: Vec<SpoolGenerationRange>,
}

fn read_spool(path: &Path) -> io::Result<Raw> {
    let mut raw = Raw::default();
    let mut reader = SpoolReader::open(path)?;
    while let Some(record) = reader.next_record()? {
        match record {
            SpoolRecord::Types(rows) => raw.types.extend(rows),
            SpoolRecord::Nodes { rows, .. } => raw.nodes.extend(rows),
            SpoolRecord::Edges { rows, .. } => {
                raw.edge_targets.extend(rows.iter().map(|row| row.target));
            }
            SpoolRecord::RootEdges { rows, .. } => raw.root_edges.extend(rows),
            SpoolRecord::DependentHandles { rows, .. } => raw.dependent_handles.extend(rows),
            SpoolRecord::StaticVars(rows) => {
                raw.static_roots
                    .extend(rows.iter().map(|row| SpoolRootEdge {
                        address: row.object_id,
                        kind: u8::MAX, // sentinel: mapped to ROOT_STATIC below
                        flags: row.flags,
                        root_id: row.root_id,
                    }));
            }
            // An RCW is a managed object the native COM side keeps alive; there is no
            // root event for it, so v1 counts it in metadata instead of inventing a root.
            SpoolRecord::Rcws(rows) => raw.rcw_count += rows.len() as u64,
            SpoolRecord::CcwRoots(rows) => {
                raw.ccw_roots.extend(rows.iter().map(|row| SpoolRootEdge {
                    address: row.object_id,
                    kind: u8::MAX - 1, // sentinel: mapped to ROOT_OTHER below
                    flags: row.flags,
                    root_id: row.root_id,
                }));
            }
            SpoolRecord::GenerationRange(row) => raw.generation_ranges.push(row),
        }
    }
    Ok(raw)
}

fn assemble(raw: &Raw, info: &BuildInfo) -> (BuildStats, Vec<(u32, u32, Vec<u8>)>) {
    // Type ids → dense indexes, in first-seen order. Nodes whose type id no BulkType
    // event named get a placeholder type each.
    let mut type_index: HashMap<u64, u32> = HashMap::with_capacity(raw.types.len());
    let mut type_names: Vec<String> = Vec::with_capacity(raw.types.len());
    let mut type_flags: Vec<u32> = Vec::with_capacity(raw.types.len());
    for row in &raw.types {
        if type_index.contains_key(&row.type_id) {
            continue;
        }
        type_index.insert(row.type_id, type_names.len() as u32);
        type_names.push(row.name.clone());
        type_flags.push(briefcase_type_flags(row.flags, &row.name));
    }

    // Objects sorted by address; the index of a node is its position here.
    let mut nodes: Vec<&SpoolNode> = raw.nodes.iter().collect();
    nodes.sort_by_key(|node| node.address);

    let n = nodes.len();
    let mut obj_type: Vec<u32> = Vec::with_capacity(n);
    let mut obj_size: Vec<u32> = Vec::with_capacity(n);
    let mut obj_address: Vec<u64> = Vec::with_capacity(n);
    let mut size_overflow: Vec<(u32, u64)> = Vec::new();
    // Placeholders are appended after the named types, so an index at or past this
    // boundary means the node's type was never named by a `BulkType` event.
    let named_types = type_index.len() as u32;
    let mut unknown_type_objects = 0u64;
    let mut heap_bytes = 0u64;
    for node in &nodes {
        heap_bytes += node.size;
        obj_address.push(node.address);
        let type_ix = match type_index.get(&node.type_id) {
            Some(&ix) => ix,
            None => {
                let ix = type_names.len() as u32;
                type_index.insert(node.type_id, ix);
                type_names.push(format!("!unknown:{:#x}", node.type_id));
                type_flags.push(0);
                ix
            }
        };
        if type_ix >= named_types {
            unknown_type_objects += 1;
        }
        obj_type.push(type_ix);
        if node.size >= u64::from(SIZE_OVERFLOW) {
            size_overflow.push((obj_size.len() as u32, node.size));
            obj_size.push(SIZE_OVERFLOW);
        } else {
            obj_size.push(node.size as u32);
        }
    }

    let lookup = |address: u64| -> Option<u32> {
        obj_address.binary_search(&address).ok().map(|ix| ix as u32)
    };

    // CSR: node i's edges are the next `edge_count` entries of the flat edge stream
    // (arrival order matches), plus dependent-handle edges keyed by this object.
    let mut dependent_by_key: HashMap<u64, Vec<u64>> = HashMap::new();
    for row in &raw.dependent_handles {
        dependent_by_key.entry(row.key).or_default().push(row.value);
    }
    let mut edge_offsets: Vec<u64> = Vec::with_capacity(n + 1);
    let mut edge_targets: Vec<u32> = Vec::with_capacity(raw.edge_targets.len());
    let mut dropped_edges = 0u64;
    edge_offsets.push(0);
    // Edges were spooled in node arrival order; consume them in that same order even
    // though the CSR is written in address order. Each node's span is recorded first.
    let mut spans: HashMap<u64, (u64, u64)> = HashMap::with_capacity(n); // address → (start, len)
    let mut cursor = 0u64;
    for node in &raw.nodes {
        let count = node.edge_count.min(raw.edge_targets.len() as u64 - cursor);
        spans.insert(node.address, (cursor, count));
        cursor += count;
    }
    dropped_edges += raw.edge_targets.len() as u64 - cursor; // unconsumed tail
    for node in &nodes {
        let &(start, count) = spans.get(&node.address).expect("span per node");
        for i in start..start + count {
            match lookup(raw.edge_targets[i as usize]) {
                Some(target) => edge_targets.push(target),
                None => dropped_edges += 1,
            }
        }
        if let Some(values) = dependent_by_key.get(&node.address) {
            for &value in values {
                match lookup(value) {
                    Some(target) => edge_targets.push(target),
                    None => dropped_edges += 1,
                }
            }
        }
        edge_offsets.push(edge_targets.len() as u64);
    }

    // Roots, mapped and sorted by object. RootEdge kind mapping per §2.3.
    let mut root_rows: Vec<(u32, u8, u8, u64)> = Vec::new();
    let mut dropped_roots = 0u64;
    let mut collect = |address: u64, kind: u8, flags: u32, root_id: u64| match lookup(address) {
        Some(object) => root_rows.push((object, kind, (flags & 0xF) as u8, root_id)),
        None => dropped_roots += 1,
    };
    for row in &raw.root_edges {
        let kind = match row.kind {
            0 => ROOT_STACK,
            1 => ROOT_FINALIZER,
            2 => ROOT_HANDLE,
            _ => ROOT_OTHER,
        };
        collect(row.address, kind, row.flags, row.root_id);
    }
    for row in &raw.static_roots {
        collect(row.address, ROOT_STATIC, row.flags, row.root_id);
    }
    for row in &raw.ccw_roots {
        collect(row.address, ROOT_OTHER, row.flags, row.root_id);
    }
    for row in &raw.dependent_handles {
        collect(row.key, ROOT_OTHER, 0, row.root_id);
    }
    root_rows.sort_by_key(|row| row.0);
    let root_count = root_rows.len() as u64;
    let mut roots: Vec<u8> = Vec::with_capacity(root_rows.len() * 16);
    for (object, kind, flags, root_id) in &root_rows {
        roots.extend_from_slice(&object.to_le_bytes());
        roots.push(*kind);
        roots.push(*flags);
        roots.extend_from_slice(&0u16.to_le_bytes());
        roots.extend_from_slice(&root_id.to_le_bytes());
    }

    // Generation per object from the generation ranges; 255 where none were captured.
    let mut ranges: Vec<(u64, u64, u8)> = raw
        .generation_ranges
        .iter()
        .map(|row| (row.start, row.start + row.used_length, row.generation))
        .collect();
    ranges.sort_unstable();
    let mut obj_generation: Vec<u8> = Vec::with_capacity(n);
    for &address in &obj_address {
        let generation = ranges
            .iter()
            .find(|&&(start, end, _)| start <= address && address < end)
            .map(|&(_, _, generation)| generation)
            .filter(|&generation| generation <= 4)
            .unwrap_or(GENERATION_UNKNOWN);
        obj_generation.push(generation);
    }

    // String table.
    let mut string_bytes: Vec<u8> = Vec::new();
    let mut string_offsets: Vec<u64> = Vec::with_capacity(type_names.len() + 1);
    for name in &type_names {
        string_offsets.push(string_bytes.len() as u64);
        string_bytes.extend_from_slice(name.as_bytes());
    }
    string_offsets.push(string_bytes.len() as u64);

    let stats = BuildStats {
        objects: n as u64,
        edges: edge_targets.len() as u64,
        roots: root_count,
        types: type_names.len() as u64,
        dropped_edges,
        dropped_roots,
        unknown_type_objects,
        heap_bytes,
        bytes: 0, // set below
    };

    let metadata = json!({
        "format": "wolf-briefcase",
        "collector_version": info.collector_version,
        "target_id": info.target_id,
        "pid": info.pid,
        "host": info.host,
        "captured_ns": info.captured_ns,
        "gc_number": info.gc_number,
        "pause_ms": info.pause_ns as f64 / 1e6,
        "runtime_version": info.runtime_version,
        "reason": info.reason,
        "command_id": info.command_id,
        "dropped_edges": stats.dropped_edges,
        "dropped_roots": stats.dropped_roots,
        "unknown_type_objects": stats.unknown_type_objects,
        "dependent_handles": raw.dependent_handles.len(),
        "rcws": raw.rcw_count,
    });
    let metadata_bytes = serde_json::to_vec(&metadata).expect("json of owned values");

    // Section payloads, in kind order. Empty sections are still listed (length 0): the
    // table is the schema, readers don't special-case absence.
    let mut overflow_bytes: Vec<u8> = Vec::with_capacity(size_overflow.len() * 16);
    for (index, size) in &size_overflow {
        overflow_bytes.extend_from_slice(&index.to_le_bytes());
        overflow_bytes.extend_from_slice(&0u32.to_le_bytes());
        overflow_bytes.extend_from_slice(&size.to_le_bytes());
    }
    let sections: Vec<(u32, u32, Vec<u8>)> = vec![
        (SECTION_METADATA, 0, metadata_bytes),
        (SECTION_STRING_BYTES, 1, string_bytes),
        (SECTION_STRING_OFFSETS, 8, u64s(&string_offsets)),
        (SECTION_TYPE_FLAGS, 4, u32s(&type_flags)),
        (SECTION_OBJ_TYPE, 4, u32s(&obj_type)),
        (SECTION_OBJ_SIZE, 4, u32s(&obj_size)),
        (SECTION_OBJ_GENERATION, 1, obj_generation),
        (SECTION_OBJ_ADDRESS, 8, u64s(&obj_address)),
        (SECTION_EDGE_OFFSETS, 8, u64s(&edge_offsets)),
        (SECTION_EDGE_TARGETS, 4, u32s(&edge_targets)),
        (SECTION_ROOTS, 16, roots),
        (SECTION_SIZE_OVERFLOW, 16, overflow_bytes),
    ];
    // `stats.bytes` is unknown until the container is written; the caller fills it in.
    (stats, sections)
}

fn write_file(out: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = out.with_extension("tmp");
    let result = (|| {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()
    })();
    if let Err(error) = result {
        let _ = std::fs::remove_file(&tmp);
        return Err(error);
    }
    // Windows rename won't overwrite; the build owns both names, so replace is safe.
    if out.exists() {
        std::fs::remove_file(out)?;
    }
    std::fs::rename(&tmp, out)
}

fn briefcase_type_flags(raw_flags: u32, name: &str) -> u32 {
    let mut flags = 0;
    if raw_flags & RAW_TYPE_ARRAY != 0 {
        flags |= BRIEFCASE_TYPE_ARRAY;
    }
    if name == "System.String" {
        flags |= BRIEFCASE_TYPE_STRING;
    }
    if raw_flags & RAW_TYPE_FINALIZABLE != 0 {
        flags |= BRIEFCASE_TYPE_FINALIZABLE;
    }
    flags
}

fn align(at: u64) -> u64 {
    at.next_multiple_of(ALIGN)
}

fn u32s(values: &[u32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

fn u64s(values: &[u64]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

/// `YYYY-MM-DDTHH-MM-SS` in UTC (`:` is not a filename character on Windows). Civil
/// date math is Howard Hinnant's algorithm — no clock dependency for a pure function.
fn utc_stamp(nanos: i64) -> String {
    let secs = nanos.div_euclid(1_000_000_000);
    let days = secs.div_euclid(86_400);
    let of_day = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    let year = if month <= 2 { year + 1 } else { year };
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}-{:02}-{:02}",
        of_day / 3600,
        (of_day / 60) % 60,
        of_day % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spool::{SpoolStaticVar, SpoolWriter};

    const FOOTER_LEN: usize = 8; // xxh3_64

    fn info() -> BuildInfo {
        BuildInfo {
            target_id: "pid:42.1@testhost".into(),
            pid: 42,
            host: "testhost".into(),
            captured_ns: 1_700_000_000_000_000_000,
            gc_number: 7,
            pause_ns: 12_500_000,
            runtime_version: Some("10.0.0".into()),
            reason: "cli".into(),
            command_id: None,
            collector_version: "0.1.0".into(),
        }
    }

    /// A small heap: three objects with out-of-order addresses, edges, one root of
    /// each flavor, one dependent handle, generation ranges, an edge to nowhere.
    fn write_test_spool(path: &Path) {
        let mut spool = SpoolWriter::create(path).expect("create");
        spool
            .write(&SpoolRecord::Types(vec![
                SpoolType {
                    type_id: 100,
                    module_id: 1,
                    flags: RAW_TYPE_ARRAY,
                    name: "App.Order[]".into(),
                },
                SpoolType {
                    type_id: 200,
                    module_id: 1,
                    flags: RAW_TYPE_FINALIZABLE,
                    name: "App.Order".into(),
                },
                SpoolType {
                    type_id: 300,
                    module_id: 1,
                    flags: 0,
                    name: "System.String".into(),
                },
            ]))
            .expect("types");
        spool
            .write(&SpoolRecord::GenerationRange(SpoolGenerationRange {
                generation: 2,
                start: 0x1000,
                used_length: 0x2800,
                reserved_length: 0x4000,
            }))
            .expect("range");
        spool
            .write(&SpoolRecord::Nodes {
                index: 0,
                rows: vec![
                    SpoolNode {
                        address: 0x3000,
                        size: 32,
                        type_id: 300,
                        edge_count: 0,
                    },
                    SpoolNode {
                        address: 0x1000,
                        size: 64,
                        type_id: 100,
                        edge_count: 2,
                    },
                    SpoolNode {
                        address: 0x2000,
                        size: 24,
                        type_id: 200,
                        edge_count: 1,
                    },
                ],
            })
            .expect("nodes");
        // Arrival order: node 0x3000 (0 edges), node 0x1000 (2 edges), node 0x2000 (1).
        spool
            .write(&SpoolRecord::Edges {
                index: 0,
                rows: vec![
                    crate::spool::SpoolEdge {
                        target: 0x2000,
                        referencing_field_id: 0,
                    },
                    crate::spool::SpoolEdge {
                        target: 0xDEAD, // outside the snapshot: dropped and counted
                        referencing_field_id: 8,
                    },
                    crate::spool::SpoolEdge {
                        target: 0x3000,
                        referencing_field_id: 0,
                    },
                ],
            })
            .expect("edges");
        spool
            .write(&SpoolRecord::RootEdges {
                index: 0,
                rows: vec![SpoolRootEdge {
                    address: 0x1000,
                    kind: 2, // Handle
                    flags: 0x1,
                    root_id: 0x500,
                }],
            })
            .expect("roots");
        spool
            .write(&SpoolRecord::StaticVars(vec![SpoolStaticVar {
                root_id: 0x600,
                object_id: 0x2000,
                type_id: 200,
                flags: 0,
                field_name: "Orders".into(),
            }]))
            .expect("statics");
        spool
            .write(&SpoolRecord::DependentHandles {
                index: 0,
                rows: vec![SpoolDependentHandle {
                    key: 0x2000,
                    value: 0x3000,
                    root_id: 0x700,
                }],
            })
            .expect("dependent");
        spool.finish().expect("finish");
    }

    /// The P2-3 reader's stand-in: enough parsing to verify the build's output.
    struct FileView<'a> {
        bytes: &'a [u8],
        sections: HashMap<u32, (u64, u64, u32)>, // kind → (offset, length, elem_size)
    }

    impl<'a> FileView<'a> {
        fn parse(bytes: &'a [u8]) -> Self {
            assert_eq!(&bytes[..8], MAGIC);
            assert_eq!(u32_at(bytes, 8), VERSION);
            let section_count = u64_at(bytes, 48) as usize;
            let mut sections = HashMap::new();
            for i in 0..section_count {
                let at = HEADER_LEN + i * SECTION_ENTRY_LEN;
                let kind = u32_at(bytes, at);
                let elem_size = u32_at(bytes, at + 4);
                let offset = u64_at(bytes, at + 8);
                let length = u64_at(bytes, at + 16);
                assert_eq!(offset % ALIGN, 0, "section {kind} alignment");
                assert!((offset + length) as usize <= bytes.len() - FOOTER_LEN);
                sections.insert(kind, (offset, length, elem_size));
            }
            let view = Self { bytes, sections };
            assert_eq!(
                xxhash_rust::xxh3::xxh3_64(&bytes[..bytes.len() - FOOTER_LEN]),
                u64_at(bytes, bytes.len() - FOOTER_LEN),
                "checksum"
            );
            view
        }

        fn section(&self, kind: u32) -> &'a [u8] {
            let (offset, length, _) = self.sections[&kind];
            &self.bytes[offset as usize..(offset + length) as usize]
        }

        fn u32s(&self, kind: u32) -> Vec<u32> {
            self.section(kind)
                .chunks_exact(4)
                .map(|c| u32::from_le_bytes(c.try_into().expect("4")))
                .collect()
        }

        fn u64s(&self, kind: u32) -> Vec<u64> {
            self.section(kind)
                .chunks_exact(8)
                .map(|c| u64::from_le_bytes(c.try_into().expect("8")))
                .collect()
        }

        fn type_name(&self, index: usize) -> String {
            let offsets = self.u64s(SECTION_STRING_OFFSETS);
            let bytes = self.section(SECTION_STRING_BYTES);
            let (start, end) = (offsets[index] as usize, offsets[index + 1] as usize);
            String::from_utf8(bytes[start..end].to_vec()).expect("utf8")
        }
    }

    fn u32_at(bytes: &[u8], at: usize) -> u32 {
        u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4"))
    }

    fn u64_at(bytes: &[u8], at: usize) -> u64 {
        u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8"))
    }

    fn build_test_briefcase() -> (tempfile::TempDir, std::path::PathBuf, BuildStats) {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool_path = dir.path().join("test.spool");
        write_test_spool(&spool_path);
        let out = dir.path().join("test.briefcase");
        let stats = build_briefcase(&spool_path, &out, &info()).expect("build");
        (dir, out, stats)
    }

    #[test]
    fn builds_a_verifiable_file() {
        let (_dir, out, stats) = build_test_briefcase();
        assert_eq!(stats.objects, 3);
        assert_eq!(stats.edges, 3); // 2 live stream edges + 1 dependent-handle edge
        assert_eq!(stats.dropped_edges, 1); // the edge to 0xDEAD
        assert_eq!(stats.roots, 3); // handle root + static root + dependent-handle root
        assert_eq!(stats.types, 3);

        let bytes = std::fs::read(&out).expect("read");
        assert_eq!(stats.bytes, bytes.len() as u64);
        let view = FileView::parse(&bytes);
        assert_eq!(u64_at(&bytes, 16), 3); // object_count
        assert_eq!(u64_at(&bytes, 24), 3); // edge_count
        assert_eq!(u64_at(&bytes, 32), 3); // root_count

        // Objects sorted by address: 0x1000, 0x2000, 0x3000 → types 100, 200, 300.
        assert_eq!(view.u64s(SECTION_OBJ_ADDRESS), vec![0x1000, 0x2000, 0x3000]);
        assert_eq!(view.u32s(SECTION_OBJ_SIZE), vec![64, 24, 32]);
        let obj_type = view.u32s(SECTION_OBJ_TYPE);
        assert_eq!(view.type_name(obj_type[0] as usize), "App.Order[]");
        assert_eq!(view.type_name(obj_type[1] as usize), "App.Order");
        assert_eq!(view.type_name(obj_type[2] as usize), "System.String");
        assert_eq!(view.section(SECTION_OBJ_GENERATION), &[2, 2, 2]);

        // Type flags: array for Order[], finalizable for Order, string for String.
        let flags = view.u32s(SECTION_TYPE_FLAGS);
        assert_eq!(
            flags[obj_type[0] as usize] & BRIEFCASE_TYPE_ARRAY,
            BRIEFCASE_TYPE_ARRAY
        );
        assert_eq!(
            flags[obj_type[1] as usize] & BRIEFCASE_TYPE_FINALIZABLE,
            BRIEFCASE_TYPE_FINALIZABLE
        );
        assert_eq!(
            flags[obj_type[2] as usize] & BRIEFCASE_TYPE_STRING,
            BRIEFCASE_TYPE_STRING
        );

        // CSR: 0x1000 → {0x2000}; 0x2000 → {0x3000, 0x3000 (dependent)}; 0x3000 → {}.
        let offsets = view.u64s(SECTION_EDGE_OFFSETS);
        let targets = view.u32s(SECTION_EDGE_TARGETS);
        assert_eq!(offsets, vec![0, 1, 3, 3]);
        assert_eq!(targets, vec![1, 2, 2]);

        // Roots sorted by object: (0, handle), (1, static), (1, dependent→other).
        let roots = view.section(SECTION_ROOTS);
        assert_eq!(roots.len(), 3 * 16);
        let root_object = |i: usize| u32_at(roots, i * 16);
        let root_kind = |i: usize| roots[i * 16 + 4];
        assert_eq!(root_object(0), 0);
        assert_eq!(root_kind(0), ROOT_HANDLE);
        assert_eq!(roots[5], 0x1); // pinning flag
        assert_eq!(root_object(1), 1);
        assert_eq!(root_kind(1), ROOT_STATIC);
        assert_eq!(root_object(2), 1);
        assert_eq!(root_kind(2), ROOT_OTHER);
        assert_eq!(u64_at(roots, 2 * 16 + 8), 0x700); // dependent root id

        // Metadata parses and carries the losses.
        let metadata: serde_json::Value =
            serde_json::from_slice(view.section(SECTION_METADATA)).expect("metadata json");
        assert_eq!(metadata["gc_number"], 7);
        assert_eq!(metadata["dropped_edges"], 1);
        assert_eq!(metadata["dependent_handles"], 1);
        assert_eq!(metadata["target_id"], "pid:42.1@testhost");
    }

    #[test]
    fn unknown_types_and_oversize_objects_are_kept() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool_path = dir.path().join("t.spool");
        let mut spool = SpoolWriter::create(&spool_path).expect("create");
        spool
            .write(&SpoolRecord::Nodes {
                index: 0,
                rows: vec![
                    SpoolNode {
                        address: 0x1000,
                        size: u64::from(u32::MAX) + 5,
                        type_id: 0x999, // never named by a BulkType event
                        edge_count: 0,
                    },
                    // Same unnamed type: the object count grows, the placeholder is shared.
                    SpoolNode {
                        address: 0x2000,
                        size: 24,
                        type_id: 0x999,
                        edge_count: 0,
                    },
                ],
            })
            .expect("nodes");
        spool.finish().expect("finish");

        let out = dir.path().join("t.briefcase");
        let stats = build_briefcase(&spool_path, &out, &info()).expect("build");
        assert_eq!(stats.unknown_type_objects, 2);
        assert_eq!(stats.types, 1); // the placeholder

        let bytes = std::fs::read(&out).expect("read");
        let view = FileView::parse(&bytes);
        assert_eq!(view.u32s(SECTION_OBJ_SIZE), vec![u32::MAX, 24]);
        let overflow = view.section(SECTION_SIZE_OVERFLOW);
        assert_eq!(overflow.len(), 16);
        assert_eq!(u32_at(overflow, 0), 0); // object index
        assert_eq!(u64_at(overflow, 8), u64::from(u32::MAX) + 5);
        let obj_type = view.u32s(SECTION_OBJ_TYPE);
        assert_eq!(view.type_name(obj_type[0] as usize), "!unknown:0x999");
        assert_eq!(obj_type[0], obj_type[1]);
        // No generation ranges were captured: everything is unknown.
        assert_eq!(
            view.section(SECTION_OBJ_GENERATION),
            &[GENERATION_UNKNOWN, GENERATION_UNKNOWN]
        );
    }

    #[test]
    fn utc_stamp_matches_known_dates() {
        assert_eq!(utc_stamp(0), "1970-01-01T00-00-00");
        assert_eq!(utc_stamp(1_700_000_000_000_000_000), "2023-11-14T22-13-20");
        assert_eq!(utc_stamp(-1_000_000_000), "1969-12-31T23-59-59");
        assert_eq!(utc_stamp(1_767_225_599_000_000_000), "2025-12-31T23-59-59");
    }

    #[test]
    fn file_name_follows_the_spec() {
        assert_eq!(
            briefcase_file_name("myhost", 42, 0),
            "myhost_42_1970-01-01T00-00-00.briefcase"
        );
    }
}
