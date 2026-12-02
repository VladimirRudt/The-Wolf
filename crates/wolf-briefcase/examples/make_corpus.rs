//! `make_corpus` — (re)generates the committed test corpus (`briefcase-format.md` §8:
//! readers must open a small briefcase per format version). Run from the repo root:
//!
//! ```text
//! cargo run -p wolf-briefcase --example make_corpus
//! ```

use std::path::{Path, PathBuf};

use wolf_briefcase::{
    SpoolEdge, SpoolGenerationRange, SpoolNode, SpoolRecord, SpoolRootEdge, SpoolType, SpoolWriter,
};

fn main() {
    let out_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../testdata/briefcase");
    std::fs::create_dir_all(&out_dir).expect("mkdir");
    let out_dir = out_dir.canonicalize().expect("testdata/briefcase");
    let out = build_corpus(&out_dir);
    println!("wrote {}", out.display());
}

/// Builds the small v1 corpus briefcase into `out_dir`; shared with the reader tests.
pub fn build_corpus(out_dir: &Path) -> PathBuf {
    let spool_path = out_dir.join("corpus.spool");
    let mut spool = SpoolWriter::create(&spool_path).expect("create spool");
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
                flags: 0x2, // finalizable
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
    spool
        .write(&SpoolRecord::Edges {
            index: 0,
            rows: vec![
                SpoolEdge {
                    target: 0x2000,
                    referencing_field_id: 0,
                },
                SpoolEdge {
                    target: 0x3000,
                    referencing_field_id: 8,
                },
                SpoolEdge {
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
                kind: 2, // handle
                flags: 0x1,
                root_id: 0x500,
            }],
        })
        .expect("roots");
    spool.finish().expect("finish");

    let info = wolf_briefcase::BuildInfo {
        target_id: "pid:1.0@corpus".into(),
        pid: 1,
        host: "corpus".into(),
        captured_ns: 1_700_000_000_000_000_000,
        gc_number: 1,
        pause_ns: 1_000_000,
        runtime_version: None,
        reason: "corpus".into(),
        command_id: None,
        collector_version: env!("CARGO_PKG_VERSION").to_owned(),
    };
    let out = out_dir.join("v1-small.briefcase");
    let stats = wolf_briefcase::build_briefcase(&spool_path, &out, &info).expect("build");
    std::fs::remove_file(&spool_path).expect("remove spool");
    println!("corpus: {} objects, {} bytes", stats.objects, stats.bytes);
    out
}
