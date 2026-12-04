//! The `.briefcase.analysis` sidecar (`docs/briefcase-format.md` §5): the analysis
//! engine's results in the same container as the snapshot, marked by [`FLAG_ANALYSIS`]
//! in the header. The five sections are one atomic product — a sidecar has all of them
//! or none. Validation at open mirrors the snapshot reader's: counts, section bounds,
//! CSR monotonicity, the checksum; corrupt sidecars produce [`ReadError`], never a
//! panic, and never make the accessors index out of bounds.

use std::io;
use std::path::Path;

use memmap2::Mmap;

use crate::build::{
    ContainerCounts, FLAG_ANALYSIS, MAGIC, SECTION_BFS_PARENT, SECTION_IDOM, SECTION_RETAINED_SIZE,
    SECTION_REV_EDGE_OFFSETS, SECTION_REV_EDGE_TARGETS, VERSION, write_container,
};
use crate::read::{
    FOOTER_LEN_SHARED as FOOTER_LEN, HEADER_LEN_SHARED as HEADER_LEN,
    SECTION_ENTRY_LEN_SHARED as SECTION_ENTRY_LEN, cast, u32_at, u64_at,
};
use crate::{ReadError, build};

/// `idom`/`bfs_parent` sentinel (§5): the virtual root — an object's idom is the
/// virtual root when only GC roots dominate it, and a root entry's bfs parent is the
/// virtual root by definition. Unreachable objects carry it too.
pub const VIRTUAL_ROOT: u32 = u32::MAX;

/// Writes a sidecar at `out` (via `<out>.tmp` + atomic rename, like the snapshot
/// build). `counts` must mirror the snapshot's header; the columns must match its
/// object/edge counts or the call fails with `InvalidInput` — a mismatched sidecar
/// would be useless to readers.
pub fn write_sidecar(
    out: &Path,
    counts: &ContainerCounts,
    idom: &[u32],
    retained: &[u64],
    rev_offsets: &[u64],
    rev_targets: &[u32],
    bfs_parent: &[u32],
) -> io::Result<u64> {
    let n = counts.objects as usize;
    let e = counts.edges as usize;
    let valid = idom.len() == n
        && retained.len() == n
        && rev_offsets.len() == n + 1
        && rev_targets.len() == e
        && bfs_parent.len() == n;
    if !valid {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "sidecar column length disagrees with the container counts",
        ));
    }
    let bytes = |values: &[u32]| {
        values
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<u8>>()
    };
    let wide = |values: &[u64]| {
        values
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<u8>>()
    };
    write_container(
        out,
        FLAG_ANALYSIS,
        counts,
        &[
            (build::SECTION_IDOM, 4, &bytes(idom)),
            (build::SECTION_RETAINED_SIZE, 8, &wide(retained)),
            (build::SECTION_REV_EDGE_OFFSETS, 8, &wide(rev_offsets)),
            (build::SECTION_REV_EDGE_TARGETS, 4, &bytes(rev_targets)),
            (build::SECTION_BFS_PARENT, 4, &bytes(bfs_parent)),
        ],
    )
}

/// The sidecar's five sections, located by kind during validation.
#[derive(Debug, Clone, Copy)]
struct Sections {
    idom: Section,
    retained: Section,
    rev_offsets: Section,
    rev_targets: Section,
    bfs_parent: Section,
}

#[derive(Debug, Clone, Copy)]
struct Section {
    offset: usize,
    length: usize,
}

/// An open sidecar: mapped, validated, ready for zero-copy queries against its
/// snapshot (columns are indexed by object, so a sidecar is only meaningful paired
/// with the briefcase it was computed from).
#[derive(Debug)]
pub struct Sidecar {
    map: Mmap,
    sections: Sections,
    objects: usize,
}

impl Sidecar {
    /// Maps and validates the sidecar at `path`.
    pub fn open(path: &Path) -> Result<Self, ReadError> {
        let file = std::fs::File::open(path)?;
        // Sidecars are write-once, like snapshots (§1.7): nothing mutates a mapped
        // file, so sharing the pages read-only is sound.
        let map = unsafe { Mmap::map(&file)? };
        let (sections, objects) = validate(&map)?;
        Ok(Self {
            map,
            sections,
            objects,
        })
    }

    fn column<T: bytemuck::Pod>(&self, section: Section) -> &[T] {
        cast(&self.map[section.offset..section.offset + section.length]).expect("validated at open")
    }

    /// Object count the columns were computed over — must equal the paired
    /// snapshot's (checked by the analysis engine, not here).
    pub fn object_count(&self) -> usize {
        self.objects
    }

    /// Immediate dominator per object; [`VIRTUAL_ROOT`] when only GC roots dominate
    /// it (or it is unreachable).
    pub fn idom(&self) -> &[u32] {
        self.column(self.sections.idom)
    }

    /// Retained size per object: bytes freed if the object died.
    pub fn retained(&self) -> &[u64] {
        self.column(self.sections.retained)
    }

    /// Reverse-graph CSR offsets (referrers instead of references).
    pub fn rev_offsets(&self) -> &[u64] {
        self.column(self.sections.rev_offsets)
    }

    /// Reverse-graph CSR targets (referrer object indexes).
    pub fn rev_targets(&self) -> &[u32] {
        self.column(self.sections.rev_targets)
    }

    /// The referrers of object `i`: the reverse-graph CSR row.
    pub fn referrers(&self, i: usize) -> &[u32] {
        let offsets = self.rev_offsets();
        &self.rev_targets()[offsets[i] as usize..offsets[i + 1] as usize]
    }

    /// Shortest-path-to-root parent per object (the referrer one step closer to a GC
    /// root); [`VIRTUAL_ROOT`] for objects roots point at directly, and for the
    /// unreachable.
    pub fn bfs_parent(&self) -> &[u32] {
        self.column(self.sections.bfs_parent)
    }
}

fn validate(bytes: &[u8]) -> Result<(Sections, usize), ReadError> {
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
    if u32_at(bytes, 12)? & FLAG_ANALYSIS == 0 {
        return Err(bad("snapshot, not an analysis sidecar"));
    }
    let split = bytes.len() - FOOTER_LEN;
    if xxhash_rust::xxh3::xxh3_64(&bytes[..split]) != u64_at(bytes, split)? {
        return Err(bad("checksum mismatch"));
    }

    let objects = u64_at(bytes, 16)? as usize;
    let edges = u64_at(bytes, 24)? as usize;
    let section_count = u64_at(bytes, 48)? as usize;

    let table_len = section_count
        .checked_mul(SECTION_ENTRY_LEN)
        .ok_or(bad("section table overflows"))?;
    if HEADER_LEN + table_len + FOOTER_LEN > bytes.len() {
        return Err(bad("section table past end of file"));
    }

    let mut sections: [Option<Section>; 5] = [None; 5];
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
        if elem_size != 0 && length as u64 % elem_size != 0 {
            return Err(bad("section length not a multiple of elem_size"));
        }
        let index = match kind {
            SECTION_IDOM => 0,
            SECTION_RETAINED_SIZE => 1,
            SECTION_REV_EDGE_OFFSETS => 2,
            SECTION_REV_EDGE_TARGETS => 3,
            SECTION_BFS_PARENT => 4,
            _ => continue, // unknown kinds are ignored (forward compatibility)
        };
        sections[index] = Some(Section { offset, length });
    }
    let [idom, retained, rev_offsets, rev_targets, bfs_parent] = sections;
    let sections = Sections {
        idom: idom.ok_or(bad("missing idom section"))?,
        retained: retained.ok_or(bad("missing retained_size section"))?,
        rev_offsets: rev_offsets.ok_or(bad("missing rev_edge_offsets section"))?,
        rev_targets: rev_targets.ok_or(bad("missing rev_edge_targets section"))?,
        bfs_parent: bfs_parent.ok_or(bad("missing bfs_parent section"))?,
    };

    // Lengths must agree with the header counts — the accessors index by object.
    let expect = |section: Section, elem: usize, count: usize| -> Result<(), ReadError> {
        if section.length != count.checked_mul(elem).ok_or(bad("count overflows"))? {
            return Err(bad("section length disagrees with header count"));
        }
        Ok(())
    };
    expect(sections.idom, 4, objects)?;
    expect(sections.retained, 8, objects)?;
    expect(sections.rev_offsets, 8, objects + 1)?;
    expect(sections.rev_targets, 4, edges)?;
    expect(sections.bfs_parent, 4, objects)?;

    let bytes_of = |section: Section| &bytes[section.offset..section.offset + section.length];

    // Reverse CSR: monotone offsets, starting at 0, ending at the edge count —
    // `referrers(i)` slices `rev_targets[offsets[i]..offsets[i + 1]]` directly.
    let rev_offsets_col: &[u64] = cast(bytes_of(sections.rev_offsets))?;
    if rev_offsets_col.first().copied() != Some(0)
        || !rev_offsets_col.windows(2).all(|pair| pair[0] <= pair[1])
        || rev_offsets_col.last().copied() != Some(edges as u64)
    {
        return Err(bad("rev_edge_offsets not a valid CSR spine"));
    }

    // Every reverse target and every idom/parent must name an object or be the
    // virtual root: accessors never bounds-check again.
    let rev_targets_col: &[u32] = cast(bytes_of(sections.rev_targets))?;
    let idom_col: &[u32] = cast(bytes_of(sections.idom))?;
    let bfs_parent_col: &[u32] = cast(bytes_of(sections.bfs_parent))?;
    let in_range = |&v: &u32| v == VIRTUAL_ROOT || (v as usize) < objects;
    if !rev_targets_col.iter().all(|&v| (v as usize) < objects)
        || !idom_col.iter().all(in_range)
        || !bfs_parent_col.iter().all(in_range)
    {
        return Err(bad("index out of range in sidecar columns"));
    }

    Ok((sections, objects))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spool::{SpoolNode, SpoolRecord, SpoolType, SpoolWriter};
    use crate::{Briefcase, BuildInfo, build_briefcase};

    fn counts() -> ContainerCounts {
        ContainerCounts {
            objects: 3,
            edges: 2,
            roots: 1,
            types: 1,
        }
    }

    /// The five column arrays of a test sidecar (idom, retained, rev_offsets,
    /// rev_targets, bfs_parent).
    type TestColumns = (Vec<u32>, Vec<u64>, Vec<u64>, Vec<u32>, Vec<u32>);

    /// Object 0 references 1 and 2; 1 and 2 are also root-reachable directly.
    fn columns() -> TestColumns {
        let idom = vec![VIRTUAL_ROOT, 0, 0];
        let retained = vec![100, 24, 40];
        let rev_offsets = vec![0, 0, 1, 2];
        let rev_targets = vec![0, 0];
        let bfs_parent = vec![VIRTUAL_ROOT, 0, 0];
        (idom, retained, rev_offsets, rev_targets, bfs_parent)
    }

    fn write_test_sidecar(path: &Path) {
        let (idom, retained, rev_offsets, rev_targets, bfs_parent) = columns();
        write_sidecar(
            path,
            &counts(),
            &idom,
            &retained,
            &rev_offsets,
            &rev_targets,
            &bfs_parent,
        )
        .expect("write");
    }

    #[test]
    fn sidecar_roundtrip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.briefcase.analysis");
        write_test_sidecar(&path);

        let sidecar = Sidecar::open(&path).expect("open");
        let (idom, retained, rev_offsets, rev_targets, bfs_parent) = columns();
        assert_eq!(sidecar.object_count(), 3);
        assert_eq!(sidecar.idom(), idom.as_slice());
        assert_eq!(sidecar.retained(), retained.as_slice());
        assert_eq!(sidecar.rev_offsets(), rev_offsets.as_slice());
        assert_eq!(sidecar.rev_targets(), rev_targets.as_slice());
        assert_eq!(sidecar.bfs_parent(), bfs_parent.as_slice());
        assert_eq!(sidecar.referrers(0), &[] as &[u32]);
        assert_eq!(sidecar.referrers(1), [0].as_slice());
        assert_eq!(sidecar.referrers(2), [0].as_slice());
    }

    #[test]
    fn rejects_mismatched_lengths_and_corruption() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.briefcase.analysis");

        // A column too short for the header counts never becomes a file.
        let (idom, retained, rev_offsets, rev_targets, bfs_parent) = columns();
        assert!(
            write_sidecar(
                &path,
                &counts(),
                &idom[..1],
                &retained,
                &rev_offsets,
                &rev_targets,
                &bfs_parent
            )
            .is_err()
        );

        write_test_sidecar(&path);
        let bytes = std::fs::read(&path).expect("read");

        // A sidecar is not a snapshot, and a snapshot is not a sidecar.
        assert!(Briefcase::open(&path).is_err());

        let mut bad = bytes.clone();
        bad[0] ^= 0xFF;
        assert!(rejected(&bad), "magic");
        let mut bad = bytes.clone();
        bad[12] = 0; // flags: not an analysis sidecar
        assert!(rejected(&bad), "flags");
        let mut bad = bytes.clone();
        let last = bad.len() - FOOTER_LEN;
        bad[last - 1] ^= 0xFF;
        assert!(rejected(&bad), "checksum");
        assert!(rejected(&bytes[..bytes.len() / 2]), "truncated");

        // A valid-checksum mutation of an idom value out of range.
        let mut bad = bytes.clone();
        let section_at = HEADER_LEN; // first entry is idom (kind 100)
        let offset = u64_at(&bad, section_at + 8).expect("offset") as usize;
        bad[offset..offset + 4].copy_from_slice(&99u32.to_le_bytes());
        let sum = xxhash_rust::xxh3::xxh3_64(&bad[..bad.len() - FOOTER_LEN]);
        let at = bad.len() - FOOTER_LEN;
        bad[at..].copy_from_slice(&sum.to_le_bytes());
        assert!(rejected(&bad), "idom out of range");
    }

    /// Validation without touching the filesystem.
    fn rejected(bytes: &[u8]) -> bool {
        validate(bytes).is_err()
    }

    #[test]
    fn sidecar_alongside_a_real_snapshot() {
        // The pairing the analysis engine relies on: a sidecar written for a real
        // briefcase opens and its counts match the snapshot's header.
        let dir = tempfile::tempdir().expect("tempdir");
        let spool_path = dir.path().join("t.spool");
        let mut spool = SpoolWriter::create(&spool_path).expect("create");
        spool
            .write(&SpoolRecord::Types(vec![SpoolType {
                type_id: 1,
                module_id: 1,
                flags: 0,
                name: "App.Thing".into(),
            }]))
            .expect("types");
        spool
            .write(&SpoolRecord::Nodes {
                index: 0,
                rows: vec![
                    SpoolNode {
                        address: 0x1000,
                        size: 32,
                        type_id: 1,
                        edge_count: 1,
                    },
                    SpoolNode {
                        address: 0x2000,
                        size: 24,
                        type_id: 1,
                        edge_count: 0,
                    },
                ],
            })
            .expect("nodes");
        spool
            .write(&SpoolRecord::Edges {
                index: 0,
                rows: vec![crate::spool::SpoolEdge {
                    target: 0x2000,
                    referencing_field_id: 0,
                }],
            })
            .expect("edges");
        spool.finish().expect("finish");
        let info = BuildInfo {
            target_id: "pid:42.1@testhost".into(),
            pid: 42,
            host: "testhost".into(),
            captured_ns: 0,
            gc_number: 1,
            pause_ns: 0,
            runtime_version: None,
            reason: "test".into(),
            command_id: None,
            collector_version: "0.1.0".into(),
        };
        let briefcase_path = dir.path().join("t.briefcase");
        let stats = build_briefcase(&spool_path, &briefcase_path, &info).expect("build");

        let n = stats.objects as usize;
        let e = stats.edges as usize;
        let sidecar_path = dir.path().join("t.briefcase.analysis");
        write_sidecar(
            &sidecar_path,
            &ContainerCounts {
                objects: stats.objects,
                edges: stats.edges,
                roots: 0,
                types: 0,
            },
            &vec![VIRTUAL_ROOT; n],
            &vec![0; n],
            &(0..=n as u64).map(|i| i.min(e as u64)).collect::<Vec<_>>(),
            &vec![0u32; e],
            &vec![VIRTUAL_ROOT; n],
        )
        .expect("write");
        let sidecar = Sidecar::open(&sidecar_path).expect("open");
        assert_eq!(sidecar.object_count(), n);
        let briefcase = Briefcase::open(&briefcase_path).expect("open snapshot");
        assert_eq!(briefcase.object_count(), n);
    }
}
