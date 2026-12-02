//! `fuzz_reader <file.briefcase> [iterations] [seed]` — the validator's long fuzz run
//! (the in-test version runs 20k mutations; use this for longer sessions). Any panic
//! aborts the run and reproduces from the seed.

use std::process::ExitCode;

const FOOTER_LEN: usize = 8;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(path) = args.next() else {
        eprintln!("usage: fuzz_reader <file.briefcase> [iterations] [seed]");
        return ExitCode::from(2);
    };
    let iterations: u32 = args
        .next()
        .and_then(|a| a.parse().ok())
        .unwrap_or(1_000_000);
    let seed: u64 = args
        .next()
        .and_then(|a| a.parse().ok())
        .unwrap_or(0xB31E_FCA5);
    let base = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("fuzz_reader: {error}");
            return ExitCode::FAILURE;
        }
    };
    if base.len() < 64 {
        eprintln!("fuzz_reader: file too small to be a briefcase");
        return ExitCode::FAILURE;
    }

    let mut rng = Rng(seed);
    for iteration in 0..iterations {
        let pick = rng.next() % 8;
        let mut mutated = base.clone();
        match pick {
            0..=2 => {
                for _ in 0..1 + rng.next() % 8 {
                    let at = (rng.next() as usize) % mutated.len();
                    mutated[at] ^= rng.next() as u8;
                }
            }
            3 => {
                let at = 8 + (rng.next() as usize) % (mutated.len() - 8 - FOOTER_LEN);
                let value = [u64::MAX, u64::MAX - 1, 1 << 40][rng.next() as usize % 3];
                let at = at & !7;
                mutated[at..at + 8].copy_from_slice(&value.to_le_bytes());
            }
            4 => mutated.truncate((rng.next() as usize) % mutated.len()),
            5 => {
                let at = (rng.next() as usize) % mutated.len();
                mutated.truncate(at);
                mutated.resize(at + (rng.next() as usize) % 512, 0);
            }
            6 => {
                // Valid checksum: deeper checks get exercised.
                for _ in 0..1 + rng.next() % 4 {
                    let at = (rng.next() as usize) % (mutated.len() - FOOTER_LEN);
                    mutated[at] ^= rng.next() as u8;
                }
                let sum = xxhash_rust::xxh3::xxh3_64(&mutated[..mutated.len() - FOOTER_LEN]);
                let at = mutated.len() - FOOTER_LEN;
                mutated[at..].copy_from_slice(&sum.to_le_bytes());
            }
            _ => {
                let len = (rng.next() as usize) % 4096;
                mutated = (0..len).map(|_| rng.next() as u8).collect();
            }
        }
        let _ = wolf_briefcase::validate(&mutated); // must return, never panic
        if iteration % 100_000 == 0 {
            println!("fuzz_reader: {iteration}/{iterations}");
        }
    }
    println!("fuzz_reader: {iterations} mutations, no panic");
    ExitCode::SUCCESS
}
