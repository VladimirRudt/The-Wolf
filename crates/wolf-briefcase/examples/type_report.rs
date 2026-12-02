//! `type_report <file.briefcase> [top N]` — per-type object counts and sizes, to
//! cross-check a built briefcase against `dotnet-gcdump report` (P2-2's oracle). Reads
//! the file with plain parsing; the memory-mapped reader lands in P2-3.

use std::collections::HashMap;
use std::process::ExitCode;

use wolf_briefcase::{MAGIC, VERSION};

const HEADER_LEN: usize = 56;
const SECTION_ENTRY_LEN: usize = 24;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(path) = args.next() else {
        eprintln!("usage: type_report <file.briefcase> [top N]");
        return ExitCode::from(2);
    };
    let top: usize = args.next().and_then(|a| a.parse().ok()).unwrap_or(25);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("type_report: {error}");
            return ExitCode::FAILURE;
        }
    };
    if bytes.len() < HEADER_LEN + 8 || &bytes[..8] != MAGIC {
        eprintln!("type_report: not a briefcase (bad magic)");
        return ExitCode::FAILURE;
    }
    let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4"));
    let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8"));
    if u32_at(8) != VERSION {
        eprintln!("type_report: version {} unsupported", u32_at(8));
        return ExitCode::FAILURE;
    }
    let (objects, edges, types) = (u64_at(16), u64_at(24), u64_at(40));
    let section_count = u64_at(48) as usize;
    let mut sections = HashMap::new();
    for i in 0..section_count {
        let at = HEADER_LEN + i * SECTION_ENTRY_LEN;
        sections.insert(
            u32_at(at),
            (u64_at(at + 8) as usize, u64_at(at + 16) as usize),
        );
    }
    let section = |kind: u32| -> &[u8] {
        let Some(&(offset, length)) = sections.get(&kind) else {
            return &[];
        };
        &bytes[offset..offset + length]
    };
    let col_u32 = |kind: u32| -> Vec<u32> {
        section(kind)
            .chunks_exact(4)
            .map(|c| u32::from_le_bytes(c.try_into().expect("4")))
            .collect()
    };
    let string_offsets: Vec<u64> = section(3)
        .chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().expect("8")))
        .collect();
    let string_bytes = section(2);
    let name = |index: u32| -> String {
        let (start, end) = (
            string_offsets[index as usize] as usize,
            string_offsets[index as usize + 1] as usize,
        );
        String::from_utf8_lossy(&string_bytes[start..end]).into_owned()
    };

    let obj_type = col_u32(5);
    let obj_size = col_u32(6);
    let mut per_type: HashMap<u32, (u64, u64)> = HashMap::new(); // type → (count, bytes)
    for i in 0..obj_type.len() {
        let entry = per_type.entry(obj_type[i]).or_default();
        entry.0 += 1;
        // u32::MAX means the real size is in size_overflow; rare enough to skip here.
        entry.1 += u64::from(obj_size[i].min(u32::MAX - 1));
    }
    let mut rows: Vec<(u32, u64, u64)> =
        per_type.into_iter().map(|(t, (n, b))| (t, n, b)).collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.2));

    let total_bytes: u64 = rows.iter().map(|row| row.2).sum();
    println!("{path}: {objects} objects, {edges} edges, {types} types, heap {total_bytes} bytes");
    println!("{:>12} {:>14}  TYPE", "COUNT", "BYTES");
    for (t, count, size) in rows.iter().take(top) {
        println!("{count:>12} {size:>14}  {}", name(*t));
    }
    ExitCode::SUCCESS
}
