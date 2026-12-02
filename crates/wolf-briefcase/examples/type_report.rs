//! `type_report <file.briefcase> [top N]` — per-type object counts and sizes, to
//! cross-check a briefcase against `dotnet-gcdump report` (P2-2's oracle) and to
//! dogfood the mmap reader (P2-3).

use std::process::ExitCode;

use wolf_briefcase::Briefcase;

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(path) = args.next() else {
        eprintln!("usage: type_report <file.briefcase> [top N]");
        return ExitCode::from(2);
    };
    let top: usize = args.next().and_then(|a| a.parse().ok()).unwrap_or(25);
    let briefcase = match Briefcase::open(path.as_ref()) {
        Ok(briefcase) => briefcase,
        Err(error) => {
            eprintln!("type_report: {error}");
            return ExitCode::FAILURE;
        }
    };

    let mut per_type: Vec<(u64, u64)> = vec![(0, 0); briefcase.type_count()]; // (count, bytes)
    for i in 0..briefcase.object_count() {
        let entry = &mut per_type[briefcase.obj_type()[i] as usize];
        entry.0 += 1;
        entry.1 += briefcase.size_of(i);
    }
    let mut rows: Vec<(u32, u64, u64)> = per_type
        .iter()
        .enumerate()
        .filter(|(_, (count, _))| *count > 0)
        .map(|(t, &(count, bytes))| (t as u32, count, bytes))
        .collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.2));

    let total_bytes: u64 = rows.iter().map(|row| row.2).sum();
    println!(
        "{path}: {} objects, {} edges, {} types, heap {total_bytes} bytes",
        briefcase.object_count(),
        briefcase.edge_targets().len(),
        briefcase.type_count(),
    );
    println!("{:>12} {:>14}  TYPE", "COUNT", "BYTES");
    for (t, count, size) in rows.iter().take(top) {
        println!("{count:>12} {size:>14}  {}", briefcase.type_name(*t));
    }
    ExitCode::SUCCESS
}
