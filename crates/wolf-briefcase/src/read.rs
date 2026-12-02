//! The memory-mapped `.briefcase` reader (`docs/briefcase-format.md` §6). Opening maps
//! the file and **validates everything accessors rely on** — counts, section bounds,
//! CSR monotonicity, type/string table consistency, checksum — so the accessors are
//! plain array indexing. Unknown section kinds are ignored (forward compatibility);
//! unknown versions are rejected. Corrupt files produce [`ReadError`], never a panic.

use std::path::Path;

use bytemuck::{Pod, Zeroable};
use memmap2::Mmap;
use thiserror::Error;

use crate::build::{
    FLAG_ANALYSIS, MAGIC, SECTION_EDGE_OFFSETS, SECTION_EDGE_TARGETS, SECTION_METADATA,
    SECTION_OBJ_ADDRESS, SECTION_OBJ_GENERATION, SECTION_OBJ_SIZE, SECTION_OBJ_TYPE, SECTION_ROOTS,
    SECTION_SIZE_OVERFLOW, SECTION_STRING_BYTES, SECTION_STRING_OFFSETS, SECTION_TYPE_FLAGS,
    VERSION,
};

const HEADER_LEN: usize = 56;
const SECTION_ENTRY_LEN: usize = 24;
const FOOTER_LEN: usize = 8;
const KNOWN_KINDS: usize = 12; // kinds 1..=12

#[derive(Debug, Error)]
pub enum ReadError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid briefcase: {0}")]
    Invalid(&'static str),
}

/// `roots` section row (`briefcase-format.md` §2.3); read by `bytemuck` cast.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct RootEntry {
    /// Object index.
    pub object: u32,
    /// 0 stack, 1 handle, 2 finalizer queue, 3 static, 4 other.
    pub kind: u8,
    /// Bit 0 pinned, bit 1 weak, bit 2 interior, bit 3 ref-counted.
    pub flags: u8,
    pub _pad: u16,
    /// Source-specific id (e.g. handle id), 0 if none.
    pub root_id: u64,
}

/// `size_overflow` row: the shallow size of objects ≥ 4 GB (rare).
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct SizeOverflow {
    pub object: u32,
    pub _pad: u32,
    pub size: u64,
}

#[derive(Debug, Clone, Copy)]
struct Section {
    offset: usize,
    length: usize,
}

/// Validated section table: where each known section lives. Cheap to copy around.
#[derive(Debug, Clone, Copy, Default)]
struct SectionTable {
    by_kind: [Option<Section>; KNOWN_KINDS],
}

impl SectionTable {
    fn get(&self, kind: u32) -> Option<Section> {
        self.by_kind.get(kind as usize - 1).copied().flatten()
    }
}

/// Validates a candidate `.briefcase` image. Everything [`Briefcase`]'s accessors
/// assume is established here; the fuzz target is this function.
pub fn validate(bytes: &[u8]) -> Result<(), ReadError> {
    validate_table(bytes).map(|_| ())
}

fn validate_table(bytes: &[u8]) -> Result<SectionTable, ReadError> {
    fn bad(message: &'static str) -> ReadError {
        ReadError::Invalid(message)
    }

    if bytes.len() < HEADER_LEN + FOOTER_LEN {
        return Err(bad("shorter than header + footer"));
    }
    if &bytes[..8] != MAGIC {
        return Err(bad("bad magic"));
    }
    if u32_at(bytes, 8)? != VERSION {
        return Err(bad("unsupported version"));
    }
    if u32_at(bytes, 12)? & FLAG_ANALYSIS != 0 {
        return Err(bad("analysis sidecar, not a snapshot"));
    }
    // The checksum covers the whole file before the footer; verifying at open costs
    // one sequential read (xxh3 runs at memory speed) and catches torn writes.
    let split = bytes.len() - FOOTER_LEN;
    if xxhash_rust::xxh3::xxh3_64(&bytes[..split]) != u64_at(bytes, split)? {
        return Err(bad("checksum mismatch"));
    }

    let objects = u64_at(bytes, 16)? as usize;
    let edges = u64_at(bytes, 24)? as usize;
    let roots = u64_at(bytes, 32)? as usize;
    let types = u64_at(bytes, 40)? as usize;
    let section_count = u64_at(bytes, 48)? as usize;

    let table_len = section_count
        .checked_mul(SECTION_ENTRY_LEN)
        .ok_or(bad("section table overflows"))?;
    if HEADER_LEN + table_len + FOOTER_LEN > bytes.len() {
        return Err(bad("section table past end of file"));
    }

    let mut table = SectionTable::default();
    for i in 0..section_count {
        let at = HEADER_LEN + i * SECTION_ENTRY_LEN;
        let kind = u32_at(bytes, at)?;
        let elem_size = u64::from(u32_at(bytes, at + 4)?);
        let offset = usize::try_from(u64_at(bytes, at + 8)?).map_err(|_| bad("offset > usize"))?;
        let length = usize::try_from(u64_at(bytes, at + 16)?).map_err(|_| bad("length > usize"))?;
        if offset % 8 != 0 {
            return Err(bad("section not 8-aligned"));
        }
        let end = offset
            .checked_add(length)
            .ok_or(bad("section bounds overflow"))?;
        if end > split {
            return Err(bad("section past end of file"));
        }
        if kind == 0 || kind as usize > KNOWN_KINDS {
            continue; // unknown section kinds are ignored (forward compatibility)
        }
        if elem_size != 0 && length as u64 % elem_size != 0 {
            return Err(bad("section length not a multiple of elem_size"));
        }
        table.by_kind[kind as usize - 1] = Some(Section { offset, length });
    }

    // Element counts must agree with the header counts.
    let expect = |kind: u32, elem: usize, count: usize| -> Result<(), ReadError> {
        let section = table.get(kind).ok_or(bad("missing section"))?;
        if section.length != count.checked_mul(elem).ok_or(bad("count overflows"))? {
            return Err(bad("section length disagrees with header count"));
        }
        Ok(())
    };
    expect(SECTION_OBJ_TYPE, 4, objects)?;
    expect(SECTION_OBJ_SIZE, 4, objects)?;
    expect(SECTION_OBJ_GENERATION, 1, objects)?;
    expect(SECTION_OBJ_ADDRESS, 8, objects)?;
    expect(SECTION_EDGE_OFFSETS, 8, objects + 1)?;
    expect(SECTION_EDGE_TARGETS, 4, edges)?;
    expect(SECTION_STRING_OFFSETS, 8, types + 1)?;
    if let Some(section) = table.get(SECTION_ROOTS) {
        if section.length != roots.checked_mul(16).ok_or(bad("count overflows"))? {
            return Err(bad("root count disagrees with header"));
        }
    }
    if objects > 0 && types == 0 {
        return Err(bad("objects but no types"));
    }

    let slice = |kind: u32| -> &[u8] {
        match table.get(kind) {
            Some(section) => &bytes[section.offset..section.offset + section.length],
            None => &[],
        }
    };

    // `obj_address` must be strictly ascending: address → index is a binary search.
    let addresses: &[u64] = cast(slice(SECTION_OBJ_ADDRESS))?;
    if !addresses.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err(bad("obj_address not strictly ascending"));
    }

    // CSR: offsets monotone, starting at 0, ending at the edge count — accessors slice
    // `edge_targets[offsets[i]..offsets[i + 1]]` directly.
    let edge_offsets: &[u64] = cast(slice(SECTION_EDGE_OFFSETS))?;
    if edge_offsets.first().copied() != Some(0)
        || !edge_offsets.windows(2).all(|pair| pair[0] <= pair[1])
        || edge_offsets.last().copied() != Some(edges as u64)
    {
        return Err(bad("edge_offsets not a valid CSR spine"));
    }

    // Every object's type index must name a type; `type_name(obj_type[i])` must be safe.
    let obj_type: &[u32] = cast(slice(SECTION_OBJ_TYPE))?;
    if obj_type.iter().any(|&t| t as usize >= types) {
        return Err(bad("obj_type index out of range"));
    }

    // String table: offsets monotone within `string_bytes`, last == its length.
    let string_offsets: &[u64] = cast(slice(SECTION_STRING_OFFSETS))?;
    let string_bytes_len = table.get(SECTION_STRING_BYTES).map_or(0, |s| s.length) as u64;
    if string_offsets.first().copied() != Some(0)
        || !string_offsets.windows(2).all(|pair| pair[0] <= pair[1])
        || string_offsets.last().copied() != Some(string_bytes_len)
    {
        return Err(bad("string_offsets inconsistent"));
    }

    // Roots and overflow rows index objects.
    let root_rows: &[RootEntry] = cast(slice(SECTION_ROOTS))?;
    if root_rows.iter().any(|row| row.object as usize >= objects) {
        return Err(bad("root object index out of range"));
    }
    let obj_size: &[u32] = cast(slice(SECTION_OBJ_SIZE))?;
    let overflow: &[SizeOverflow] = cast(slice(SECTION_SIZE_OVERFLOW))?;
    if overflow
        .iter()
        .any(|row| row.object as usize >= objects || obj_size[row.object as usize] != u32::MAX)
    {
        return Err(bad("size_overflow index out of range or not overflowed"));
    }

    // Metadata is a UTF-8 JSON blob; readers may skip parsing, but it must be text.
    if let Some(section) = table.get(SECTION_METADATA) {
        if std::str::from_utf8(slice(SECTION_METADATA)).is_err() || section.length == 0 {
            return Err(bad("metadata is not UTF-8"));
        }
    }

    Ok(table)
}

pub(crate) fn u32_at(bytes: &[u8], at: usize) -> Result<u32, ReadError> {
    let field = bytes
        .get(at..at + 4)
        .ok_or(ReadError::Invalid("header field past end of file"))?;
    Ok(u32::from_le_bytes(field.try_into().expect("4")))
}

pub(crate) fn u64_at(bytes: &[u8], at: usize) -> Result<u64, ReadError> {
    let field = bytes
        .get(at..at + 8)
        .ok_or(ReadError::Invalid("header field past end of file"))?;
    Ok(u64::from_le_bytes(field.try_into().expect("8")))
}

/// Validated cast of a section to a typed slice; fails (not panics) on misalignment.
pub(crate) fn cast<T: Pod>(bytes: &[u8]) -> Result<&[T], ReadError> {
    bytemuck::try_cast_slice(bytes).map_err(|_| ReadError::Invalid("section misaligned or partial"))
}

/// Header layout shared with the sidecar reader (`docs/briefcase-format.md` §2.1).
pub(crate) const HEADER_LEN_SHARED: usize = HEADER_LEN;
pub(crate) const SECTION_ENTRY_LEN_SHARED: usize = SECTION_ENTRY_LEN;
pub(crate) const FOOTER_LEN_SHARED: usize = FOOTER_LEN;

/// An open `.briefcase`: mapped, validated, ready for zero-copy queries. Cheap to open
/// (validation is a few O(N) passes plus the checksum's sequential read).
#[derive(Debug)]
pub struct Briefcase {
    map: Mmap,
    table: SectionTable,
}

impl Briefcase {
    /// Maps and validates `path`.
    pub fn open(path: &Path) -> Result<Self, ReadError> {
        let file = std::fs::File::open(path)?;
        // Briefcases are write-once (§1.7): nothing mutates a mapped file, so sharing
        // the pages read-only is sound.
        let map = unsafe { Mmap::map(&file)? };
        let table = validate_table(&map)?;
        Ok(Self { map, table })
    }

    fn section(&self, kind: u32) -> &[u8] {
        match self.table.get(kind) {
            Some(section) => &self.map[section.offset..section.offset + section.length],
            None => &[],
        }
    }

    fn column<T: Pod>(&self, kind: u32) -> &[T] {
        cast(self.section(kind)).expect("validated at open")
    }

    /// Raw metadata JSON (UTF-8, checked at open).
    pub fn metadata(&self) -> &str {
        std::str::from_utf8(self.section(SECTION_METADATA)).expect("validated at open")
    }

    pub fn object_count(&self) -> usize {
        self.obj_address().len()
    }

    pub fn type_count(&self) -> usize {
        self.string_offsets().len() - 1
    }

    pub fn type_name(&self, index: u32) -> &str {
        let offsets = self.string_offsets();
        let start = offsets[index as usize] as usize;
        let end = offsets[index as usize + 1] as usize;
        std::str::from_utf8(&self.section(SECTION_STRING_BYTES)[start..end])
            .unwrap_or("!invalid-utf8")
    }

    pub fn type_flags(&self) -> &[u32] {
        self.column(SECTION_TYPE_FLAGS)
    }

    pub fn obj_type(&self) -> &[u32] {
        self.column(SECTION_OBJ_TYPE)
    }

    /// Shallow sizes; `u32::MAX` marks an overflow row — use [`Briefcase::size_of`].
    pub fn obj_size(&self) -> &[u32] {
        self.column(SECTION_OBJ_SIZE)
    }

    /// The shallow size of object `i`, resolving `size_overflow`.
    pub fn size_of(&self, i: usize) -> u64 {
        let size = self.obj_size()[i];
        if size != u32::MAX {
            return u64::from(size);
        }
        let overflow = self.size_overflow();
        let row = overflow
            .binary_search_by_key(&(i as u32), |row| row.object)
            .expect("overflow row validated at open");
        overflow[row].size
    }

    pub fn obj_generation(&self) -> &[u8] {
        self.section(SECTION_OBJ_GENERATION)
    }

    pub fn obj_address(&self) -> &[u64] {
        self.column(SECTION_OBJ_ADDRESS)
    }

    pub fn edge_offsets(&self) -> &[u64] {
        self.column(SECTION_EDGE_OFFSETS)
    }

    pub fn edge_targets(&self) -> &[u32] {
        self.column(SECTION_EDGE_TARGETS)
    }

    /// The references of object `i` (§6): the CSR row.
    pub fn refs(&self, i: usize) -> &[u32] {
        let offsets = self.edge_offsets();
        &self.edge_targets()[offsets[i] as usize..offsets[i + 1] as usize]
    }

    pub fn roots(&self) -> &[RootEntry] {
        self.column(SECTION_ROOTS)
    }

    fn string_offsets(&self) -> &[u64] {
        self.column(SECTION_STRING_OFFSETS)
    }

    fn size_overflow(&self) -> &[SizeOverflow] {
        self.column(SECTION_SIZE_OVERFLOW)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spool::{
        SpoolEdge, SpoolGenerationRange, SpoolNode, SpoolRecord, SpoolRootEdge, SpoolType,
        SpoolWriter,
    };
    use crate::{BuildInfo, build_briefcase};

    fn info() -> BuildInfo {
        BuildInfo {
            target_id: "pid:42.1@testhost".into(),
            pid: 42,
            host: "testhost".into(),
            captured_ns: 0,
            gc_number: 7,
            pause_ns: 1_000_000,
            runtime_version: None,
            reason: "test".into(),
            command_id: None,
            collector_version: "0.1.0".into(),
        }
    }

    /// Builds a small briefcase and returns its bytes plus the temp dir keeping it alive.
    fn built_bytes() -> (tempfile::TempDir, Vec<u8>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let spool_path = dir.path().join("t.spool");
        let mut spool = SpoolWriter::create(&spool_path).expect("create");
        spool
            .write(&SpoolRecord::Types(vec![
                SpoolType {
                    type_id: 100,
                    module_id: 1,
                    flags: 0x8, // array
                    name: "App.Order[]".into(),
                },
                SpoolType {
                    type_id: 200,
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
                used_length: 0x2000,
                reserved_length: 0x4000,
            }))
            .expect("range");
        spool
            .write(&SpoolRecord::Nodes {
                index: 0,
                rows: vec![
                    SpoolNode {
                        address: 0x2000,
                        size: 24,
                        type_id: 200,
                        edge_count: 0,
                    },
                    SpoolNode {
                        address: 0x1000,
                        size: 64,
                        type_id: 100,
                        edge_count: 1,
                    },
                ],
            })
            .expect("nodes");
        spool
            .write(&SpoolRecord::Edges {
                index: 0,
                rows: vec![SpoolEdge {
                    target: 0x2000,
                    referencing_field_id: 0,
                }],
            })
            .expect("edges");
        spool
            .write(&SpoolRecord::RootEdges {
                index: 0,
                rows: vec![SpoolRootEdge {
                    address: 0x1000,
                    kind: 2,
                    flags: 0x1,
                    root_id: 0x500,
                }],
            })
            .expect("roots");
        spool.finish().expect("finish");
        let out = dir.path().join("t.briefcase");
        build_briefcase(&spool_path, &out, &info()).expect("build");
        let bytes = std::fs::read(&out).expect("read");
        (dir, bytes)
    }

    #[test]
    fn opens_what_the_writer_builds() {
        let (dir, bytes) = built_bytes();
        let path = dir.path().join("t.briefcase");
        assert_eq!(std::fs::read(&path).expect("read"), bytes); // sanity
        let briefcase = Briefcase::open(&path).expect("open");

        assert_eq!(briefcase.object_count(), 2);
        assert_eq!(briefcase.type_count(), 2);
        assert_eq!(briefcase.obj_address(), &[0x1000, 0x2000]);
        assert_eq!(briefcase.obj_size(), &[64, 24]);
        assert_eq!(briefcase.size_of(0), 64);
        assert_eq!(briefcase.obj_generation(), &[2, 2]);
        assert_eq!(briefcase.obj_type(), &[0, 1]);
        assert_eq!(briefcase.type_name(0), "App.Order[]");
        assert_eq!(briefcase.type_name(1), "System.String");
        assert_eq!(briefcase.type_flags(), &[1, 2]); // array, string
        assert_eq!(briefcase.refs(0), &[1]);
        assert_eq!(briefcase.refs(1), &[] as &[u32]);
        assert_eq!(briefcase.roots().len(), 1);
        assert_eq!(briefcase.roots()[0].object, 0);
        assert_eq!(briefcase.roots()[0].kind, crate::ROOT_HANDLE);
        assert_eq!(briefcase.roots()[0].root_id, 0x500);
        let metadata: serde_json::Value =
            serde_json::from_str(briefcase.metadata()).expect("metadata json");
        assert_eq!(metadata["gc_number"], 7);
    }

    #[test]
    fn opens_the_committed_corpus() {
        // The per-version corpus (`briefcase-format.md` §8): readers must open all of
        // them. Regenerate with `cargo run -p wolf-briefcase --example make_corpus`.
        let corpus = concat!(env!("CARGO_MANIFEST_DIR"), "/../../testdata/briefcase");
        let mut found = 0;
        for entry in std::fs::read_dir(corpus).expect("corpus dir") {
            let path = entry.expect("entry").path();
            if path.extension().is_some_and(|ext| ext == "briefcase") {
                found += 1;
                let briefcase = Briefcase::open(&path)
                    .unwrap_or_else(|error| panic!("corpus {}: {error}", path.display()));
                assert!(briefcase.object_count() > 0);
                assert!(briefcase.type_count() > 0);
            }
        }
        assert!(found > 0, "no corpus files in {corpus}");
    }

    #[test]
    fn rejects_corruption() {
        let (_dir, bytes) = built_bytes();

        // Bad magic, bad version, truncation, bad checksum.
        let mut bad = bytes.clone();
        bad[0] ^= 0xFF;
        assert!(validate(&bad).is_err(), "magic");
        let mut bad = bytes.clone();
        bad[8] = 99;
        assert!(validate(&bad).is_err(), "version");
        assert!(validate(&bytes[..bytes.len() / 2]).is_err(), "truncated");
        let mut bad = bytes.clone();
        let last = bad.len() - FOOTER_LEN;
        bad[last - 1] ^= 0xFF; // payload byte, checksum no longer matches
        assert!(validate(&bad).is_err(), "checksum");

        // A header count that disagrees with its section. Recomputing the checksum
        // keeps the test focused on the count check, not the checksum.
        let mut bad = bytes.clone();
        let count = u64_at(&bad, 16).expect("count") + 1;
        bad[16..24].copy_from_slice(&count.to_le_bytes());
        let sum = xxhash_rust::xxh3::xxh3_64(&bad[..bad.len() - FOOTER_LEN]);
        let at = bad.len() - FOOTER_LEN;
        bad[at..].copy_from_slice(&sum.to_le_bytes());
        assert!(validate(&bad).is_err(), "count");
    }

    /// A tiny deterministic PRNG (xorshift64*) for the mutation fuzz: no dependencies,
    /// same sequence every run, and failures reproduce from the seed.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
    }

    /// `briefcase-format.md` §6 / roadmap P2-2's done-when: corrupted files are
    /// rejected without panics. Mutates a valid file (bit flips, truncations, count
    /// and offset corruption) and feeds pure garbage; every input must return an
    /// `Ok`/`Err`, never panic. Run longer via the `fuzz_reader` example.
    #[test]
    fn corrupted_files_never_panic() {
        let (_dir, bytes) = built_bytes();
        fuzz(&bytes, 20_000, 0xB31E_FCA5);
    }

    fn fuzz(base: &[u8], iterations: u32, seed: u64) {
        let mut rng = Rng(seed);
        for _ in 0..iterations {
            let pick = rng.next() % 8;
            let mut mutated = base.to_vec();
            match pick {
                0..=2 => {
                    // Flip a few random bytes.
                    for _ in 0..1 + rng.next() % 8 {
                        let at = (rng.next() as usize) % mutated.len();
                        mutated[at] ^= rng.next() as u8;
                    }
                }
                3 => {
                    // Corrupt a header count or a section-table field with an extreme
                    // value (u32/u64::MAX, huge counts) — arithmetic must not overflow.
                    let at = 8 + (rng.next() as usize) % (mutated.len() - 8 - FOOTER_LEN);
                    let value = [u64::MAX, u64::MAX - 1, 1 << 40][rng.next() as usize % 3];
                    let at = at & !7; // aligned field start
                    mutated[at..at + 8].copy_from_slice(&value.to_le_bytes());
                }
                4 => {
                    mutated.truncate((rng.next() as usize) % mutated.len());
                }
                5 => {
                    // Truncate mid-section and re-extend with zeros.
                    let at = (rng.next() as usize) % mutated.len();
                    mutated.truncate(at);
                    mutated.resize(at + (rng.next() as usize) % 512, 0);
                }
                6 => {
                    // Keep the checksum valid so deeper checks get exercised.
                    for _ in 0..1 + rng.next() % 4 {
                        let at = (rng.next() as usize) % (mutated.len() - FOOTER_LEN);
                        mutated[at] ^= rng.next() as u8;
                    }
                    let sum = xxhash_rust::xxh3::xxh3_64(&mutated[..mutated.len() - FOOTER_LEN]);
                    let at = mutated.len() - FOOTER_LEN;
                    mutated[at..].copy_from_slice(&sum.to_le_bytes());
                }
                _ => {
                    // Pure garbage of a plausible size.
                    let len = (rng.next() as usize) % 4096;
                    mutated = (0..len).map(|_| rng.next() as u8).collect();
                }
            }
            let _ = validate(&mutated); // must return, never panic
        }
    }
}
