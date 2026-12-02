//! The capture spool (`docs/briefcase-format.md` §4, pass 1): the raw material of one
//! heap dump, appended to a temp file as it streams in while the target is paused —
//! decoded rows, no processing. Pass 2 (the two-pass build) reads it back after the GC.
//!
//! Layout (little-endian, versioned from the first commit):
//!
//! ```text
//! header:  magic b"WOLFSPOL" (8) | version u32 (1) | flags u32 (0)
//! record:  kind u8 | pad [u8;3] | payload_len u32 | payload
//! ```
//!
//! Bulk records carry a block `index` so the build can detect dropped blocks (a gap
//! means the runtime shed events; the snapshot must fail). Strings are length-prefixed
//! UTF-8 (type names, static field names — never contents).

use std::fs::File;
use std::io::{self, BufWriter, Read, Write};
use std::path::Path;

const MAGIC: &[u8; 8] = b"WOLFSPOL";
const VERSION: u32 = 1;

const KIND_TYPES: u8 = 1;
const KIND_NODES: u8 = 2;
const KIND_EDGES: u8 = 3;
const KIND_ROOT_EDGES: u8 = 4;
const KIND_DEPENDENT_HANDLES: u8 = 5;
const KIND_STATIC_VARS: u8 = 6;
const KIND_RCWS: u8 = 7;
const KIND_CCW_ROOTS: u8 = 8;
const KIND_GENERATION_RANGE: u8 = 9;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolType {
    pub type_id: u64,
    pub module_id: u64,
    pub flags: u32,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolNode {
    pub address: u64,
    pub size: u64,
    pub type_id: u64,
    pub edge_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolEdge {
    pub target: u64,
    pub referencing_field_id: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolRootEdge {
    pub address: u64,
    /// Raw `GCRootKind`; mapped to `RootEntry.kind` at build time (the mapping is
    /// defined here, in `wolf-briefcase` — see `briefcase-format.md` §2.3).
    pub kind: u8,
    pub flags: u32,
    pub root_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolDependentHandle {
    pub key: u64,
    pub value: u64,
    pub root_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpoolStaticVar {
    pub root_id: u64,
    pub object_id: u64,
    pub type_id: u64,
    pub flags: u32,
    pub field_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolRcw {
    pub object_id: u64,
    pub type_id: u64,
    pub i_unknown: u64,
    pub ref_count: u32,
    pub flags: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolCcw {
    pub root_id: u64,
    pub object_id: u64,
    pub type_id: u64,
    pub i_unknown: u64,
    pub ref_count: u32,
    pub flags: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolGenerationRange {
    pub generation: u8,
    pub start: u64,
    pub used_length: u64,
    pub reserved_length: u64,
}

/// One spool record, as read back by the build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpoolRecord {
    Types(Vec<SpoolType>),
    Nodes {
        index: u32,
        rows: Vec<SpoolNode>,
    },
    Edges {
        index: u32,
        rows: Vec<SpoolEdge>,
    },
    RootEdges {
        index: u32,
        rows: Vec<SpoolRootEdge>,
    },
    DependentHandles {
        index: u32,
        rows: Vec<SpoolDependentHandle>,
    },
    StaticVars(Vec<SpoolStaticVar>),
    Rcws(Vec<SpoolRcw>),
    CcwRoots(Vec<SpoolCcw>),
    GenerationRange(SpoolGenerationRange),
}

/// Appends records to a fresh spool file. Drop without `finish` leaves a truncated
/// file; the reader rejects it (no valid end) — either way capture deletes it on failure.
#[derive(Debug)]
pub struct SpoolWriter {
    file: BufWriter<File>,
}

impl SpoolWriter {
    pub fn create(path: &Path) -> io::Result<Self> {
        let mut file = BufWriter::new(File::create(path)?);
        file.write_all(MAGIC)?;
        file.write_all(&VERSION.to_le_bytes())?;
        file.write_all(&0u32.to_le_bytes())?; // flags
        Ok(Self { file })
    }

    pub fn write(&mut self, record: &SpoolRecord) -> io::Result<()> {
        let mut payload = Vec::new();
        let kind = match record {
            SpoolRecord::Types(rows) => {
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.type_id);
                    put_u64(&mut payload, row.module_id);
                    put_u32(&mut payload, row.flags);
                    put_str(&mut payload, &row.name);
                }
                KIND_TYPES
            }
            SpoolRecord::Nodes { index, rows } => {
                put_u32(&mut payload, *index);
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.address);
                    put_u64(&mut payload, row.size);
                    put_u64(&mut payload, row.type_id);
                    put_u64(&mut payload, row.edge_count);
                }
                KIND_NODES
            }
            SpoolRecord::Edges { index, rows } => {
                put_u32(&mut payload, *index);
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.target);
                    put_u32(&mut payload, row.referencing_field_id);
                }
                KIND_EDGES
            }
            SpoolRecord::RootEdges { index, rows } => {
                put_u32(&mut payload, *index);
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.address);
                    payload.push(row.kind);
                    put_u32(&mut payload, row.flags);
                    put_u64(&mut payload, row.root_id);
                }
                KIND_ROOT_EDGES
            }
            SpoolRecord::DependentHandles { index, rows } => {
                put_u32(&mut payload, *index);
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.key);
                    put_u64(&mut payload, row.value);
                    put_u64(&mut payload, row.root_id);
                }
                KIND_DEPENDENT_HANDLES
            }
            SpoolRecord::StaticVars(rows) => {
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.root_id);
                    put_u64(&mut payload, row.object_id);
                    put_u64(&mut payload, row.type_id);
                    put_u32(&mut payload, row.flags);
                    put_str(&mut payload, &row.field_name);
                }
                KIND_STATIC_VARS
            }
            SpoolRecord::Rcws(rows) => {
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.object_id);
                    put_u64(&mut payload, row.type_id);
                    put_u64(&mut payload, row.i_unknown);
                    put_u32(&mut payload, row.ref_count);
                    put_u32(&mut payload, row.flags);
                }
                KIND_RCWS
            }
            SpoolRecord::CcwRoots(rows) => {
                put_u32(&mut payload, rows.len() as u32);
                for row in rows {
                    put_u64(&mut payload, row.root_id);
                    put_u64(&mut payload, row.object_id);
                    put_u64(&mut payload, row.type_id);
                    put_u64(&mut payload, row.i_unknown);
                    put_u32(&mut payload, row.ref_count);
                    put_u32(&mut payload, row.flags);
                }
                KIND_CCW_ROOTS
            }
            SpoolRecord::GenerationRange(row) => {
                payload.push(row.generation);
                put_u64(&mut payload, row.start);
                put_u64(&mut payload, row.used_length);
                put_u64(&mut payload, row.reserved_length);
                KIND_GENERATION_RANGE
            }
        };
        self.file.write_all(&[kind, 0, 0, 0])?;
        self.file.write_all(&(payload.len() as u32).to_le_bytes())?;
        self.file.write_all(&payload)
    }

    /// Flushes and fsyncs; the spool is complete only after this.
    pub fn finish(mut self) -> io::Result<()> {
        self.file.flush()?;
        self.file.get_ref().sync_all()
    }
}

/// Reads a spool back, one record at a time. Unknown kinds are skipped (the writer and
/// the build version together; this is defense, not compatibility).
#[derive(Debug)]
pub struct SpoolReader {
    file: File,
}

impl SpoolReader {
    pub fn open(path: &Path) -> io::Result<Self> {
        let mut file = File::open(path)?;
        let mut header = [0u8; 16];
        file.read_exact(&mut header)?;
        if &header[..8] != MAGIC {
            return Err(bad("not a wolf spool (bad magic)"));
        }
        let version = u32::from_le_bytes(header[8..12].try_into().expect("slice"));
        if version != VERSION {
            return Err(bad(&format!("spool version {version}, expected {VERSION}")));
        }
        Ok(Self { file })
    }

    /// The next record, or `None` at a clean end. A truncated record is an error, not
    /// an end: a crashed capture must not read as a complete spool.
    pub fn next_record(&mut self) -> io::Result<Option<SpoolRecord>> {
        let mut head = [0u8; 8];
        let mut read = 0;
        while read < head.len() {
            match self.file.read(&mut head[read..]) {
                Ok(0) if read == 0 => return Ok(None), // clean end, on a record boundary
                Ok(0) => return Err(bad("truncated record header")),
                Ok(n) => read += n,
                Err(error) => return Err(error),
            }
        }
        let kind = head[0];
        let len = u32::from_le_bytes(head[4..8].try_into().expect("slice")) as usize;
        let mut payload = vec![0u8; len];
        self.file.read_exact(&mut payload).map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                bad("truncated record payload")
            } else {
                error
            }
        })?;
        let mut cursor = Cursor(&payload);
        let record = match kind {
            KIND_TYPES => {
                let count = cursor.u32()?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolType {
                        type_id: cursor.u64()?,
                        module_id: cursor.u64()?,
                        flags: cursor.u32()?,
                        name: cursor.string()?,
                    });
                }
                SpoolRecord::Types(rows)
            }
            KIND_NODES => {
                let (index, count) = block(&mut cursor)?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolNode {
                        address: cursor.u64()?,
                        size: cursor.u64()?,
                        type_id: cursor.u64()?,
                        edge_count: cursor.u64()?,
                    });
                }
                SpoolRecord::Nodes { index, rows }
            }
            KIND_EDGES => {
                let (index, count) = block(&mut cursor)?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolEdge {
                        target: cursor.u64()?,
                        referencing_field_id: cursor.u32()?,
                    });
                }
                SpoolRecord::Edges { index, rows }
            }
            KIND_ROOT_EDGES => {
                let (index, count) = block(&mut cursor)?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolRootEdge {
                        address: cursor.u64()?,
                        kind: cursor.u8()?,
                        flags: cursor.u32()?,
                        root_id: cursor.u64()?,
                    });
                }
                SpoolRecord::RootEdges { index, rows }
            }
            KIND_DEPENDENT_HANDLES => {
                let (index, count) = block(&mut cursor)?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolDependentHandle {
                        key: cursor.u64()?,
                        value: cursor.u64()?,
                        root_id: cursor.u64()?,
                    });
                }
                SpoolRecord::DependentHandles { index, rows }
            }
            KIND_STATIC_VARS => {
                let count = cursor.u32()?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolStaticVar {
                        root_id: cursor.u64()?,
                        object_id: cursor.u64()?,
                        type_id: cursor.u64()?,
                        flags: cursor.u32()?,
                        field_name: cursor.string()?,
                    });
                }
                SpoolRecord::StaticVars(rows)
            }
            KIND_RCWS => {
                let count = cursor.u32()?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolRcw {
                        object_id: cursor.u64()?,
                        type_id: cursor.u64()?,
                        i_unknown: cursor.u64()?,
                        ref_count: cursor.u32()?,
                        flags: cursor.u32()?,
                    });
                }
                SpoolRecord::Rcws(rows)
            }
            KIND_CCW_ROOTS => {
                let count = cursor.u32()?;
                let mut rows = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    rows.push(SpoolCcw {
                        root_id: cursor.u64()?,
                        object_id: cursor.u64()?,
                        type_id: cursor.u64()?,
                        i_unknown: cursor.u64()?,
                        ref_count: cursor.u32()?,
                        flags: cursor.u32()?,
                    });
                }
                SpoolRecord::CcwRoots(rows)
            }
            KIND_GENERATION_RANGE => SpoolRecord::GenerationRange(SpoolGenerationRange {
                generation: cursor.u8()?,
                start: cursor.u64()?,
                used_length: cursor.u64()?,
                reserved_length: cursor.u64()?,
            }),
            // Unknown record: skip it, keep reading.
            _ => return self.next_record(),
        };
        if !cursor.0.is_empty() {
            return Err(bad("record payload has trailing bytes"));
        }
        Ok(Some(record))
    }
}

fn block(cursor: &mut Cursor<'_>) -> io::Result<(u32, u32)> {
    Ok((cursor.u32()?, cursor.u32()?))
}

fn bad(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_owned())
}

fn put_u32(bytes: &mut Vec<u8>, value: u32) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_le_bytes());
}

fn put_str(bytes: &mut Vec<u8>, value: &str) {
    put_u32(bytes, value.len() as u32);
    bytes.extend_from_slice(value.as_bytes());
}

struct Cursor<'a>(&'a [u8]);

impl Cursor<'_> {
    fn take(&mut self, n: usize) -> io::Result<&[u8]> {
        if self.0.len() < n {
            return Err(bad("short record payload"));
        }
        let (head, tail) = self.0.split_at(n);
        self.0 = tail;
        Ok(head)
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("slice")))
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().expect("slice")))
    }

    fn string(&mut self) -> io::Result<String> {
        let len = self.u32()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| bad("name is not UTF-8"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(records: &[SpoolRecord]) -> io::Result<Vec<SpoolRecord>> {
        let dir = std::env::temp_dir().join(format!("wolf-spool-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("test.spool");
        let mut writer = SpoolWriter::create(&path)?;
        for record in records {
            writer.write(record)?;
        }
        writer.finish()?;

        let mut reader = SpoolReader::open(&path)?;
        let mut read = Vec::new();
        while let Some(record) = reader.next_record()? {
            read.push(record);
        }
        std::fs::remove_dir_all(&dir).ok();
        Ok(read)
    }

    fn every_kind() -> Vec<SpoolRecord> {
        vec![
            SpoolRecord::Types(vec![SpoolType {
                type_id: 1,
                module_id: 2,
                flags: 0xA,
                name: "App.OrderView".to_owned(),
            }]),
            SpoolRecord::Nodes {
                index: 0,
                rows: vec![SpoolNode {
                    address: 0x1000,
                    size: 64,
                    type_id: 1,
                    edge_count: 1,
                }],
            },
            SpoolRecord::Edges {
                index: 0,
                rows: vec![SpoolEdge {
                    target: 0x2000,
                    referencing_field_id: 0,
                }],
            },
            SpoolRecord::RootEdges {
                index: 0,
                rows: vec![SpoolRootEdge {
                    address: 0x1000,
                    kind: 2,
                    flags: 0x9,
                    root_id: 0x5000,
                }],
            },
            SpoolRecord::DependentHandles {
                index: 0,
                rows: vec![SpoolDependentHandle {
                    key: 0x1000,
                    value: 0x2000,
                    root_id: 0x6000,
                }],
            },
            SpoolRecord::StaticVars(vec![SpoolStaticVar {
                root_id: 0x7000,
                object_id: 0x1000,
                type_id: 1,
                flags: 1,
                field_name: "Orders".to_owned(),
            }]),
            SpoolRecord::Rcws(vec![SpoolRcw {
                object_id: 0x1000,
                type_id: 1,
                i_unknown: 0x8000,
                ref_count: 3,
                flags: 0,
            }]),
            SpoolRecord::CcwRoots(vec![SpoolCcw {
                root_id: 0x9000,
                object_id: 0x1000,
                type_id: 1,
                i_unknown: 0x8000,
                ref_count: 1,
                flags: 0,
            }]),
            SpoolRecord::GenerationRange(SpoolGenerationRange {
                generation: 3,
                start: 0x7F00_0000,
                used_length: 0x1000,
                reserved_length: 0x8000,
            }),
        ]
    }

    #[test]
    fn records_roundtrip() {
        let records = every_kind();
        assert_eq!(roundtrip(&records).expect("roundtrip"), records);
    }

    #[test]
    fn rejects_bad_magic_and_truncation() {
        let dir = std::env::temp_dir().join(format!("wolf-spool-test-bad-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("bad.spool");
        std::fs::write(&path, b"NOTSPOOL........").expect("write");
        assert!(SpoolReader::open(&path).is_err());

        // A truncated record payload must not read as a clean end.
        let mut writer = SpoolWriter::create(&path).expect("create");
        writer
            .write(&SpoolRecord::GenerationRange(SpoolGenerationRange {
                generation: 2,
                start: 1,
                used_length: 2,
                reserved_length: 3,
            }))
            .expect("write");
        writer.finish().expect("finish");
        let len = std::fs::metadata(&path).expect("meta").len();
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open");
        file.set_len(len - 4).expect("truncate");
        drop(file);
        let mut reader = SpoolReader::open(&path).expect("open");
        assert!(reader.next_record().is_err());
        std::fs::remove_dir_all(&dir).ok();
    }
}
