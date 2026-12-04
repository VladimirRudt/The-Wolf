//! Allocation sampling (`docs/roadmap.md` P3-2): the runtime's `GCAllocationTick`
//! (GC keyword, Verbose; fires once per ~100 KiB allocated per thread) carries the
//! allocated type's name inline, and with stackwalk on the event's stack says where.
//! Method names resolve from `MethodLoadVerbose` (JIT during the session) and
//! `MethodDCStopVerbose` rundown events (already-JITted code, sent at session stop).
//!
//! Stacks arrive as instruction pointers, but rundown names arrive only at the end, so
//! [`AllocAggregator`] accumulates raw addresses; call [`AllocAggregator::resolve`] once
//! the stream has ended (rundown received) to get named frames.

use std::collections::HashMap;

use wolf_nettrace::Event;

use crate::events_decoding::Decoded;

const RUNTIME_PROVIDER: &str = "Microsoft-Windows-DotNETRuntime";
const RUNDOWN_PROVIDER: &str = "Microsoft-Windows-DotNETRuntimeRundown";

/// One `GCAllocationTick` sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocTick {
    /// Allocated bytes (`AllocationAmount64`).
    pub amount: u64,
    /// False for the small-object heap (gen0), true for LOH (`AllocationKind`).
    pub large: bool,
    pub type_name: String,
    pub thread_id: u64,
}

/// A JITted method's address range and display name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MethodLoad {
    pub start: u64,
    pub size: u32,
    /// `Namespace.Name` (namespace empty for global methods).
    pub name: String,
}

/// What an event of the allocation session decodes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AllocEvent {
    Tick(AllocTick),
    Method(MethodLoad),
}

/// Decodes `GCAllocationTick` (id 10) and method (re)load events (id 141/143) of the
/// runtime and rundown providers; everything else is `Other`.
pub fn decode_alloc_event(event: &Event<'_>) -> Decoded<AllocEvent> {
    let metadata = event.metadata;
    match (metadata.provider.as_str(), metadata.event_id) {
        (RUNTIME_PROVIDER, 10) => decode_tick(event.payload)
            .map(AllocEvent::Tick)
            .map_or(Decoded::Unreadable, Decoded::Value),
        (RUNTIME_PROVIDER, 141 | 143) | (RUNDOWN_PROVIDER, 143 | 144) => {
            decode_method(event.payload)
                .map(AllocEvent::Method)
                .map_or(Decoded::Unreadable, Decoded::Value)
        }
        _ => Decoded::Other,
    }
}

/// `GCAllocationTick_V3`: AllocationAmount u32, AllocationKind u32, ClrInstanceID u16,
/// AllocationAmount64 u64, TypeID ptr, TypeName wstr, HeapIndex u32, Address ptr.
fn decode_tick(payload: &[u8]) -> Option<AllocTick> {
    let p = Payload(payload);
    let kind = p.u32(4)?;
    let amount = p.u64(10)?;
    // TypeID at 18 (8 bytes), then the NUL-terminated UTF-16 name at 26.
    let type_name = utf16z(&payload[26..])?;
    Some(AllocTick {
        amount,
        large: kind != 0,
        type_name,
        thread_id: 0, // the caller takes it from the event header
    })
}

/// `MethodLoadVerbose_V1` / `MethodDCStopVerbose_V1` (rundown id 144): MethodID, ModuleID,
/// MethodStartAddress (ptr), MethodSize u32, MethodToken u32, MethodFlags u32, then
/// MethodNamespace, MethodName, MethodSignature wstr.
fn decode_method(payload: &[u8]) -> Option<MethodLoad> {
    let p = Payload(payload);
    let start = p.u64(16)?;
    let size = p.u32(24)?;
    let rest = &payload[36..];
    let namespace = utf16z(rest)?;
    // +2: the namespace's NUL terminator.
    let name = utf16z(&rest[utf16_len(&namespace) + 2..])?;
    Some(MethodLoad {
        start,
        size,
        name: if namespace.is_empty() {
            name
        } else {
            format!("{namespace}.{name}")
        },
    })
}

/// Reads a NUL-terminated UTF-16 string at the start of `data`; `None` if unterminated.
fn utf16z(data: &[u8]) -> Option<String> {
    let mut units = Vec::new();
    for pair in data.chunks_exact(2) {
        let unit = u16::from_le_bytes([pair[0], pair[1]]);
        if unit == 0 {
            return Some(String::from_utf16_lossy(&units));
        }
        units.push(unit);
    }
    None
}

/// Byte length of `text` as UTF-16, without a terminator.
fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count() * 2
}

/// Resolves instruction pointers to method names by address range (TraceEvent does the
/// same: a JITted frame's IP lies in [start, start + size) of its method).
#[derive(Debug, Default)]
pub struct SymbolTable {
    /// Sorted by start.
    methods: Vec<MethodLoad>,
}

impl SymbolTable {
    pub fn insert(&mut self, method: MethodLoad) {
        self.methods.push(method);
    }

    /// Sorts for lookups; call once the rundown is complete.
    pub fn finish(&mut self) {
        self.methods.sort_by_key(|m| m.start);
    }

    pub fn resolve(&self, ip: u64) -> Option<&str> {
        // Last method with start <= ip, then check the range.
        let i = self
            .methods
            .partition_point(|m| m.start <= ip)
            .checked_sub(1)?;
        let method = &self.methods[i];
        if ip < method.start + u64::from(method.size) {
            Some(&method.name)
        } else {
            None
        }
    }
}

/// Per (type, stack) accumulation of sampled allocations.
#[derive(Debug, Default)]
pub struct AllocAggregator {
    /// Raw stacks; frames resolve after the rundown.
    rows: HashMap<(String, Box<[u64]>), AllocRow>,
    /// Sampled bytes per heap (small = gen0, large = LOH), for the gen0/LOH
    /// reconstruction (P3-3).
    pub small_bytes: u64,
    pub large_bytes: u64,
    pub ticks: u64,
    pub unreadable: u64,
}

/// Totals of one (type, stack) key.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AllocRow {
    pub bytes: u64,
    pub samples: u64,
}

impl AllocAggregator {
    /// Feeds one decoded event (from [`decode_alloc_event`], which the caller runs once
    /// per event — tick payloads carry strings, so decoding twice would double the
    /// allocations): ticks accumulate, method loads go into `symbols`.
    pub fn on_decoded(
        &mut self,
        decoded: Decoded<AllocEvent>,
        stack: &[u64],
        symbols: &mut SymbolTable,
    ) {
        match decoded {
            Decoded::Value(AllocEvent::Tick(tick)) => {
                self.ticks += 1;
                if tick.large {
                    self.large_bytes += tick.amount;
                } else {
                    self.small_bytes += tick.amount;
                }
                self.rows
                    .entry((tick.type_name, stack.to_vec().into_boxed_slice()))
                    .or_default()
                    .add(tick.amount);
            }
            Decoded::Value(AllocEvent::Method(method)) => symbols.insert(method),
            Decoded::Unreadable => self.unreadable += 1,
            Decoded::Other => {}
        }
    }

    /// The accumulated rows with frames resolved through `symbols` (call after
    /// `symbols.finish()`). Frame 0 is the innermost (EventPipe stacks are leaf-first).
    pub fn resolve(&self, symbols: &SymbolTable) -> Vec<ResolvedAlloc> {
        let mut out: Vec<ResolvedAlloc> = self
            .rows
            .iter()
            .map(|((type_name, stack), row)| ResolvedAlloc {
                type_name: type_name.clone(),
                frames: stack
                    .iter()
                    .map(|ip| {
                        symbols
                            .resolve(*ip)
                            .map(str::to_owned)
                            .unwrap_or_else(|| format!("{ip:#x}"))
                    })
                    .collect(),
                row: *row,
            })
            .collect();
        out.sort_by_key(|row| std::cmp::Reverse(row.row.bytes));
        out
    }
}

/// One aggregated row after symbol resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAlloc {
    pub type_name: String,
    /// Resolved frames, leaf first.
    pub frames: Vec<String>,
    pub row: AllocRow,
}

impl AllocRow {
    fn add(&mut self, bytes: u64) {
        self.bytes += bytes;
        self.samples += 1;
    }
}

#[derive(Clone, Copy)]
struct Payload<'a>(&'a [u8]);

impl Payload<'_> {
    fn u32(self, offset: usize) -> Option<u32> {
        let bytes = self.0.get(offset..offset + 4)?;
        Some(u32::from_le_bytes(bytes.try_into().ok()?))
    }

    fn u64(self, offset: usize) -> Option<u64> {
        let bytes = self.0.get(offset..offset + 8)?;
        Some(u64::from_le_bytes(bytes.try_into().ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tick_payload(amount: u64, kind: u32, type_name: &str) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&(amount as u32).to_le_bytes());
        p.extend_from_slice(&kind.to_le_bytes());
        p.extend_from_slice(&0u16.to_le_bytes()); // ClrInstanceID
        p.extend_from_slice(&amount.to_le_bytes());
        p.extend_from_slice(&0xDEADu64.to_le_bytes()); // TypeID
        for unit in type_name.encode_utf16().chain([0]) {
            p.extend_from_slice(&unit.to_le_bytes());
        }
        p
    }

    fn method_payload(start: u64, size: u32, namespace: &str, name: &str) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&1u64.to_le_bytes()); // MethodID
        p.extend_from_slice(&2u64.to_le_bytes()); // ModuleID
        p.extend_from_slice(&start.to_le_bytes());
        p.extend_from_slice(&size.to_le_bytes());
        p.extend_from_slice(&3u32.to_le_bytes()); // token
        p.extend_from_slice(&0u32.to_le_bytes()); // flags
        for text in [namespace, name, ""] {
            for unit in text.encode_utf16().chain([0]) {
                p.extend_from_slice(&unit.to_le_bytes());
            }
        }
        p
    }

    #[test]
    fn decodes_a_tick() {
        let tick = decode_tick(&tick_payload(70_000, 1, "App.Order[]")).expect("tick");
        assert_eq!(tick.amount, 70_000);
        assert!(tick.large);
        assert_eq!(tick.type_name, "App.Order[]");
    }

    #[test]
    fn decodes_a_method_load() {
        let method =
            decode_method(&method_payload(0x1000, 0x40, "System.Text", "Encode")).expect("method");
        assert_eq!(method.start, 0x1000);
        assert_eq!(method.size, 0x40);
        assert_eq!(method.name, "System.Text.Encode");
    }

    #[test]
    fn symbols_resolve_by_address_range() {
        let mut symbols = SymbolTable::default();
        symbols.insert(MethodLoad {
            start: 0x1000,
            size: 0x40,
            name: "A.f".to_owned(),
        });
        symbols.insert(MethodLoad {
            start: 0x2000,
            size: 0x80,
            name: "B.g".to_owned(),
        });
        symbols.finish();
        assert_eq!(symbols.resolve(0x1000), Some("A.f"));
        assert_eq!(symbols.resolve(0x103F), Some("A.f"));
        assert_eq!(symbols.resolve(0x207F), Some("B.g"));
        assert_eq!(symbols.resolve(0x1040), None);
        assert_eq!(symbols.resolve(0x9000), None);
    }

    #[test]
    fn aggregates_by_type_and_stack() {
        let mut aggregator = AllocAggregator::default();
        aggregator
            .rows
            .entry(("App.Order".to_owned(), vec![1u64, 0x100].into_boxed_slice()))
            .or_default()
            .add(100);
        aggregator
            .rows
            .entry(("App.Order".to_owned(), vec![1u64, 0x100].into_boxed_slice()))
            .or_default()
            .add(200);
        aggregator
            .rows
            .entry(("App.Line".to_owned(), vec![3u64].into_boxed_slice()))
            .or_default()
            .add(50);

        let mut symbols = SymbolTable::default();
        symbols.insert(MethodLoad {
            start: 1,
            size: 10,
            name: "A.f".to_owned(),
        });
        symbols.finish();
        let rows = aggregator.resolve(&symbols);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].row.bytes, 300);
        assert_eq!(rows[0].frames, vec!["A.f".to_owned(), "0x100".to_owned()]);
    }
}
