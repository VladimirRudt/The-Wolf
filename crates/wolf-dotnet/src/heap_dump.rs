//! Heap-snapshot capture (`docs/collector-dotnet.md` §6.2): the dump session's provider
//! constants and the payload decoders for the `GCBulk*` event family. Layouts verified
//! against `ClrEtwAll.man` (dotnet/runtime); the session shape against
//! `EventPipeDotNetHeapDumper.cs` (dotnet/diagnostics).
//!
//! Bulk events are arrays of equal rows behind a small header (`Count`, `ClrInstanceID`,
//! and for node/edge blocks a block `Index` — its continuity is the integrity check: a
//! gap means the runtime dropped a block and the snapshot must fail). Rows are decoded,
//! not processed: building the graph is the briefcase build's job (`briefcase-format.md`
//! §4). Root kinds/flags stay raw here; their mapping to briefcase enums lives in
//! `wolf-briefcase`.

use wolf_nettrace::Event;

use crate::events_decoding::Decoded;

/// The runtime provider every dump event comes from.
pub const HEAP_DUMP_PROVIDER: &str = "Microsoft-Windows-DotNETRuntime";
/// `GCHeapSnapshot = GC | GCHeapCollect | GCHeapDump | GCHeapAndTypeNames | Type`
/// (`ClrTraceEventParser.Keywords`); `GCHeapCollect` is what induces the full GC.
pub const GC_HEAP_SNAPSHOT_KEYWORDS: u64 = 0x1 | 0x80_0000 | 0x10_0000 | 0x100_0000 | 0x8_0000;
/// `GCHeapSurvivalAndMovement`: adds `GCGenerationRange` (generation address ranges).
pub const GENERATION_RANGES_KEYWORD: u64 = 0x40_0000;
/// The dump session's keywords: snapshot plus generation ranges.
pub const HEAP_DUMP_KEYWORDS: u64 = GC_HEAP_SNAPSHOT_KEYWORDS | GENERATION_RANGES_KEYWORD;
/// The short pre-dump session that makes the runtime flush its type table, so `BulkType`
/// events carry complete names (`EventPipeDotNetHeapDumper`).
pub const TYPE_FLUSH_PROVIDER: &str = "Microsoft-DotNETCore-SampleProfiler";

/// The command the .NET collector accepts for a heap snapshot (`collector-dotnet.md` §6).
pub const COMMAND_HEAP_SNAPSHOT: &str = "heap_snapshot";
/// The artifact kind a heap snapshot produces (`collector-dotnet.md` §6.4).
pub const ARTIFACT_KIND_BRIEFCASE: &str = "briefcase";
/// Snapshot lifecycle event kinds (`collector-dotnet.md` §4).
pub const EVENT_SNAPSHOT_STARTED: &str = "dotnet.snapshot.started";
pub const EVENT_SNAPSHOT_FINISHED: &str = "dotnet.snapshot.finished";
pub const EVENT_SNAPSHOT_FAILED: &str = "dotnet.snapshot.failed";

/// One decoded dump event. Bulk rows are decoded into vectors: a dump is a bounded
/// burst on its own thread, not the telemetry hot path.
#[derive(Debug, Clone, PartialEq)]
pub enum HeapDumpEvent {
    /// `BulkType` (15): type id → module, flags (`TypeFlagsMap`), name. Emitted outside
    /// the dump GC too — collect for the whole session.
    Types(Vec<TypeRow>),
    /// `GCBulkNode` (18): one block of objects.
    Nodes { index: u32, rows: Vec<NodeRow> },
    /// `GCBulkEdge` (19): one block of references, consumed in stream order by node
    /// edge counts.
    Edges { index: u32, rows: Vec<EdgeRow> },
    /// `GCBulkRootEdge` (16): stack/handle/finalizer roots.
    RootEdges { index: u32, rows: Vec<RootEdgeRow> },
    /// `GCBulkRootConditionalWeakTableElementEdge` (17): dependent handles, key → value.
    DependentHandleEdges {
        index: u32,
        rows: Vec<DependentHandleRow>,
    },
    /// `GCBulkRootStaticVar` (38): static roots with type and field name.
    StaticVars(Vec<StaticVarRow>),
    /// `GCBulkRCW` (37): COM runtime-callable wrappers.
    Rcws(Vec<RcwRow>),
    /// `GCBulkRootCCW` (36): COM callable wrappers as roots.
    CcwRoots(Vec<CcwRow>),
    /// `GCGenerationRange` (23): one segment's generation address range.
    GenerationRange(GenerationRangeRow),
    /// `GenAwareBegin` (206): the runtime is about to walk a generation-aware heap.
    GenAwareBegin { count: u32 },
    /// `GenAwareEnd` (207): the walk is done.
    GenAwareEnd { count: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeRow {
    pub type_id: u64,
    pub module_id: u64,
    /// `TypeFlagsMap` (0x1 Delegate, 0x2 Finalizable, 0x4 ExternallyImplementedCOMObject,
    /// 0x8 Array, 0x10 ModuleBaseAddress, 0x100+ array rank bits).
    pub flags: u32,
    /// May be empty (arrays and module placeholders); naming fallbacks are analysis-side.
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NodeRow {
    pub address: u64,
    pub size: u64,
    pub type_id: u64,
    pub edge_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeRow {
    pub target: u64,
    pub referencing_field_id: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RootEdgeRow {
    pub address: u64,
    /// `GCRootKind` (0 Stack, 1 Finalizer, 2 Handle, 3 Older, 4 SizedRef, 5 Overflow,
    /// 6 DependentHandle, 7 NewFQ, 8 Steal, 9 BGC).
    pub kind: u8,
    /// `GCRootFlags` (0x1 Pinning, 0x2 WeakRef, 0x4 Interior, 0x8 RefCounted).
    pub flags: u32,
    pub root_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DependentHandleRow {
    pub key: u64,
    pub value: u64,
    pub root_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticVarRow {
    pub root_id: u64,
    pub object_id: u64,
    pub type_id: u64,
    /// `GCRootStaticVarFlags` (0x1 ThreadLocal, 0x2 AppDomain).
    pub flags: u32,
    pub field_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RcwRow {
    pub object_id: u64,
    pub type_id: u64,
    pub i_unknown: u64,
    pub ref_count: u32,
    pub flags: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CcwRow {
    pub root_id: u64,
    pub object_id: u64,
    pub type_id: u64,
    pub i_unknown: u64,
    pub ref_count: u32,
    pub flags: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationRangeRow {
    pub generation: u8,
    pub start: u64,
    pub used_length: u64,
    pub reserved_length: u64,
}

/// Decodes one event of the dump session. The pointer size comes from the trace header
/// (`win:Pointer` fields are 4 or 8 bytes depending on the target).
pub fn decode_heap_dump_event(event: &Event<'_>) -> Decoded<HeapDumpEvent> {
    if event.metadata.provider != HEAP_DUMP_PROVIDER {
        return Decoded::Other;
    }
    decode_payload(
        event.metadata.event_id,
        event.trace.pointer_size,
        event.payload,
    )
}

fn decode_payload(event_id: u32, pointer_size: u32, payload: &[u8]) -> Decoded<HeapDumpEvent> {
    let pointer_size = pointer_size as usize;
    if pointer_size != 4 && pointer_size != 8 {
        return Decoded::Unreadable;
    }
    let mut cursor = Cursor {
        bytes: payload,
        at: 0,
        ptr: pointer_size,
    };
    let decoded = match event_id {
        15 => types(&mut cursor),
        18 => nodes(&mut cursor),
        19 => edges(&mut cursor),
        16 => root_edges(&mut cursor),
        17 => dependent_handles(&mut cursor),
        38 => static_vars(&mut cursor),
        37 => rcws(&mut cursor),
        36 => ccws(&mut cursor),
        23 => generation_range(&mut cursor),
        206 => cursor
            .u32()
            .map(|count| HeapDumpEvent::GenAwareBegin { count }),
        207 => cursor
            .u32()
            .map(|count| HeapDumpEvent::GenAwareEnd { count }),
        _ => return Decoded::Other,
    };
    decoded.map_or(Decoded::Unreadable, Decoded::Value)
}

fn types(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let count = cursor.u32()?;
    cursor.u16()?; // ClrInstanceID
    let mut rows = Vec::with_capacity(count.min(1 << 16) as usize);
    for _ in 0..count {
        let type_id = cursor.u64()?;
        let module_id = cursor.u64()?;
        cursor.u32()?; // TypeNameID
        let flags = cursor.u32()?;
        cursor.u8()?; // CorElementType
        let name = cursor.utf16z()?;
        let type_parameters = cursor.u32()?;
        for _ in 0..type_parameters.min(1 << 10) {
            cursor.u64()?;
        }
        rows.push(TypeRow {
            type_id,
            module_id,
            flags,
            name,
        });
    }
    Some(HeapDumpEvent::Types(rows))
}

fn nodes(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let (index, count) = header(cursor)?;
    let mut rows = Vec::with_capacity(count.min(1 << 20) as usize);
    for _ in 0..count {
        rows.push(NodeRow {
            address: cursor.ptr()?,
            size: cursor.u64()?,
            type_id: cursor.u64()?,
            edge_count: cursor.u64()?,
        });
    }
    Some(HeapDumpEvent::Nodes { index, rows })
}

fn edges(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let (index, count) = header(cursor)?;
    let mut rows = Vec::with_capacity(count.min(1 << 20) as usize);
    for _ in 0..count {
        rows.push(EdgeRow {
            target: cursor.ptr()?,
            referencing_field_id: cursor.u32()?,
        });
    }
    Some(HeapDumpEvent::Edges { index, rows })
}

fn root_edges(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let (index, count) = header(cursor)?;
    let mut rows = Vec::with_capacity(count.min(1 << 16) as usize);
    for _ in 0..count {
        rows.push(RootEdgeRow {
            address: cursor.ptr()?,
            kind: cursor.u8()?,
            flags: cursor.u32()?,
            root_id: cursor.ptr()?,
        });
    }
    Some(HeapDumpEvent::RootEdges { index, rows })
}

fn dependent_handles(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let (index, count) = header(cursor)?;
    let mut rows = Vec::with_capacity(count.min(1 << 16) as usize);
    for _ in 0..count {
        rows.push(DependentHandleRow {
            key: cursor.ptr()?,
            value: cursor.ptr()?,
            root_id: cursor.ptr()?,
        });
    }
    Some(HeapDumpEvent::DependentHandleEdges { index, rows })
}

fn static_vars(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let count = cursor.u32()?;
    cursor.u64()?; // AppDomainID
    cursor.u16()?; // ClrInstanceID
    let mut rows = Vec::with_capacity(count.min(1 << 16) as usize);
    for _ in 0..count {
        rows.push(StaticVarRow {
            root_id: cursor.u64()?,
            object_id: cursor.u64()?,
            type_id: cursor.u64()?,
            flags: cursor.u32()?,
            field_name: cursor.utf16z()?,
        });
    }
    Some(HeapDumpEvent::StaticVars(rows))
}

fn rcws(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let count = cursor.u32()?;
    cursor.u16()?; // ClrInstanceID
    let mut rows = Vec::with_capacity(count.min(1 << 12) as usize);
    for _ in 0..count {
        let object_id = cursor.u64()?;
        let type_id = cursor.u64()?;
        let i_unknown = cursor.u64()?;
        cursor.u64()?; // VTable
        rows.push(RcwRow {
            object_id,
            type_id,
            i_unknown,
            ref_count: cursor.u32()?,
            flags: cursor.u32()?,
        });
    }
    Some(HeapDumpEvent::Rcws(rows))
}

fn ccws(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let count = cursor.u32()?;
    cursor.u16()?; // ClrInstanceID
    let mut rows = Vec::with_capacity(count.min(1 << 12) as usize);
    for _ in 0..count {
        let root_id = cursor.u64()?;
        let object_id = cursor.u64()?;
        let type_id = cursor.u64()?;
        let i_unknown = cursor.u64()?;
        let ref_count = cursor.u32()?;
        cursor.u32()?; // PeggedRefCount
        rows.push(CcwRow {
            root_id,
            object_id,
            type_id,
            i_unknown,
            ref_count,
            flags: cursor.u32()?,
        });
    }
    Some(HeapDumpEvent::CcwRoots(rows))
}

fn generation_range(cursor: &mut Cursor<'_>) -> Option<HeapDumpEvent> {
    let row = GenerationRangeRow {
        generation: cursor.u8()?,
        start: cursor.ptr()?,
        used_length: cursor.u64()?,
        reserved_length: cursor.u64()?,
    };
    Some(HeapDumpEvent::GenerationRange(row))
}

/// The `Index`, `Count`, `ClrInstanceID` header of the block-based bulk events.
fn header(cursor: &mut Cursor<'_>) -> Option<(u32, u32)> {
    let index = cursor.u32()?;
    let count = cursor.u32()?;
    cursor.u16()?; // ClrInstanceID
    Some((index, count))
}

/// Little-endian fields, contiguous (EventPipe payloads pack without padding).
struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
    ptr: usize,
}

impl Cursor<'_> {
    fn take(&mut self, n: usize) -> Option<&[u8]> {
        let bytes = self.bytes.get(self.at..self.at + n)?;
        self.at += n;
        Some(bytes)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn ptr(&mut self) -> Option<u64> {
        match self.ptr {
            8 => self.u64(),
            _ => Some(u64::from(self.u32()?)),
        }
    }

    /// A UTF-16LE null-terminated string, as EventPipe writes `win:UnicodeString`.
    fn utf16z(&mut self) -> Option<String> {
        let mut units = Vec::new();
        loop {
            let unit = self.u16()?;
            if unit == 0 {
                return Some(String::from_utf16_lossy(&units));
            }
            units.push(unit);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(event_id: u32, payload: &[u8]) -> Decoded<HeapDumpEvent> {
        decode_payload(event_id, 8, payload)
    }

    fn utf16z(text: &str) -> Vec<u8> {
        let mut bytes: Vec<u8> = text.encode_utf16().flat_map(u16::to_le_bytes).collect();
        bytes.extend_from_slice(&[0, 0]);
        bytes
    }

    #[test]
    fn decodes_bulk_type_rows() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&1u32.to_le_bytes()); // Count
        payload.extend_from_slice(&0u16.to_le_bytes()); // ClrInstanceID
        payload.extend_from_slice(&0xAAAAu64.to_le_bytes()); // TypeID
        payload.extend_from_slice(&0xBBBBu64.to_le_bytes()); // ModuleID
        payload.extend_from_slice(&7u32.to_le_bytes()); // TypeNameID
        payload.extend_from_slice(&0xAu32.to_le_bytes()); // Flags: Finalizable | Array
        payload.push(0); // CorElementType
        payload.extend_from_slice(&utf16z("App.OrderView"));
        payload.extend_from_slice(&0u32.to_le_bytes()); // TypeParameterCount

        assert_eq!(
            decode(15, &payload),
            Decoded::Value(HeapDumpEvent::Types(vec![TypeRow {
                type_id: 0xAAAA,
                module_id: 0xBBBB,
                flags: 0xA,
                name: "App.OrderView".to_owned(),
            }]))
        );
    }

    #[test]
    fn decodes_node_and_edge_blocks() {
        let mut nodes = Vec::new();
        nodes.extend_from_slice(&3u32.to_le_bytes()); // Index
        nodes.extend_from_slice(&1u32.to_le_bytes()); // Count
        nodes.extend_from_slice(&0u16.to_le_bytes()); // ClrInstanceID
        nodes.extend_from_slice(&0x1000u64.to_le_bytes()); // Address
        nodes.extend_from_slice(&64u64.to_le_bytes()); // Size
        nodes.extend_from_slice(&0xAAAAu64.to_le_bytes()); // TypeID
        nodes.extend_from_slice(&2u64.to_le_bytes()); // EdgeCount

        assert_eq!(
            decode(18, &nodes),
            Decoded::Value(HeapDumpEvent::Nodes {
                index: 3,
                rows: vec![NodeRow {
                    address: 0x1000,
                    size: 64,
                    type_id: 0xAAAA,
                    edge_count: 2,
                }],
            })
        );

        let mut edges = Vec::new();
        edges.extend_from_slice(&3u32.to_le_bytes()); // Index
        edges.extend_from_slice(&2u32.to_le_bytes()); // Count
        edges.extend_from_slice(&0u16.to_le_bytes()); // ClrInstanceID
        edges.extend_from_slice(&0x2000u64.to_le_bytes()); // Value
        edges.extend_from_slice(&0u32.to_le_bytes()); // ReferencingFieldID
        edges.extend_from_slice(&0x3000u64.to_le_bytes());
        edges.extend_from_slice(&8u32.to_le_bytes());

        assert_eq!(
            decode(19, &edges),
            Decoded::Value(HeapDumpEvent::Edges {
                index: 3,
                rows: vec![
                    EdgeRow {
                        target: 0x2000,
                        referencing_field_id: 0,
                    },
                    EdgeRow {
                        target: 0x3000,
                        referencing_field_id: 8,
                    },
                ],
            })
        );
    }

    #[test]
    fn decodes_root_edges_with_packed_fields() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&0u32.to_le_bytes()); // Index
        payload.extend_from_slice(&1u32.to_le_bytes()); // Count
        payload.extend_from_slice(&0u16.to_le_bytes()); // ClrInstanceID
        payload.extend_from_slice(&0x4000u64.to_le_bytes()); // RootedNodeAddress
        payload.push(2); // GCRootKind: Handle
        payload.extend_from_slice(&0x9u32.to_le_bytes()); // GCRootFlags: Pinning | RefCounted
        payload.extend_from_slice(&0x5000u64.to_le_bytes()); // GCRootID

        assert_eq!(
            decode(16, &payload),
            Decoded::Value(HeapDumpEvent::RootEdges {
                index: 0,
                rows: vec![RootEdgeRow {
                    address: 0x4000,
                    kind: 2,
                    flags: 0x9,
                    root_id: 0x5000,
                }],
            })
        );
    }

    #[test]
    fn decodes_generation_range() {
        let mut payload = Vec::new();
        payload.push(3); // Generation: LOH
        payload.extend_from_slice(&0x7F00_0000u64.to_le_bytes()); // RangeStart
        payload.extend_from_slice(&0x1000u64.to_le_bytes()); // RangeUsedLength
        payload.extend_from_slice(&0x8000u64.to_le_bytes()); // RangeReservedLength
        payload.extend_from_slice(&0u16.to_le_bytes()); // ClrInstanceID

        assert_eq!(
            decode(23, &payload),
            Decoded::Value(HeapDumpEvent::GenerationRange(GenerationRangeRow {
                generation: 3,
                start: 0x7F00_0000,
                used_length: 0x1000,
                reserved_length: 0x8000,
            }))
        );
    }

    #[test]
    fn decodes_32_bit_pointers() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&0u32.to_le_bytes()); // Index
        payload.extend_from_slice(&1u32.to_le_bytes()); // Count
        payload.extend_from_slice(&0u16.to_le_bytes()); // ClrInstanceID
        payload.extend_from_slice(&0x1000u32.to_le_bytes()); // Address (4 bytes)
        payload.extend_from_slice(&64u64.to_le_bytes());
        payload.extend_from_slice(&0xAAAAu64.to_le_bytes());
        payload.extend_from_slice(&0u64.to_le_bytes());

        assert_eq!(
            decode_payload(18, 4, &payload),
            Decoded::Value(HeapDumpEvent::Nodes {
                index: 0,
                rows: vec![NodeRow {
                    address: 0x1000,
                    size: 64,
                    type_id: 0xAAAA,
                    edge_count: 0,
                }],
            })
        );
    }

    #[test]
    fn truncated_payloads_are_unreadable_and_other_events_are_other() {
        let mut nodes = Vec::new();
        nodes.extend_from_slice(&0u32.to_le_bytes());
        nodes.extend_from_slice(&2u32.to_le_bytes()); // Count says 2 rows...
        nodes.extend_from_slice(&0u16.to_le_bytes());
        nodes.extend_from_slice(&[0; 8]); // ...but the payload holds less than one
        assert_eq!(decode(18, &nodes), Decoded::Unreadable);

        assert_eq!(decode(84, &[]), Decoded::Other);
    }
}
