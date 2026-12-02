//! Shared hand-built graphs for the analysis tests (P2-6's "verified on small
//! hand-built graphs"). `leak_briefcase` is the reference scenario's shape: a static
//! root keeps a PriceFeed alive, its handler list holds two OrderViews, and both
//! share one OrderLine list — the diamond that exercises dominator intersection.
//!
//! Objects (indexes are address order):
//!
//! ```text
//! 0 PriceFeed(100) ──► 1 Handler[](60) ──► 2 OrderView(40) ──► 3 OrderLine[](80)
//!                          │
//!                          └──► 4 OrderView(40) ───────────────┘
//! ```
//!
//! `chain_briefcase` is the scale check: a root-anchored chain of N objects.

use wolf_briefcase::{
    Briefcase, BuildInfo, SpoolEdge, SpoolGenerationRange, SpoolNode, SpoolRecord, SpoolStaticVar,
    SpoolType, SpoolWriter, build_briefcase,
};

fn info() -> BuildInfo {
    BuildInfo {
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
    }
}

pub fn build_from_spool(rows: NodesAndEdges) -> (tempfile::TempDir, Briefcase, u64) {
    let dir = tempfile::tempdir().expect("tempdir");
    let spool_path = dir.path().join("t.spool");
    let mut spool = SpoolWriter::create(&spool_path).expect("create");
    spool
        .write(&SpoolRecord::Types(vec![
            SpoolType {
                type_id: 10,
                module_id: 1,
                flags: 0,
                name: "App.PriceFeed".into(),
            },
            SpoolType {
                type_id: 20,
                module_id: 1,
                flags: 0,
                name: "App.Handler[]".into(),
            },
            SpoolType {
                type_id: 30,
                module_id: 1,
                flags: 0,
                name: "App.OrderView".into(),
            },
            SpoolType {
                type_id: 40,
                module_id: 1,
                flags: 0,
                name: "App.OrderLine[]".into(),
            },
        ]))
        .expect("types");
    spool
        .write(&SpoolRecord::GenerationRange(SpoolGenerationRange {
            generation: 2,
            start: 0,
            used_length: u64::MAX / 2,
            reserved_length: u64::MAX / 2,
        }))
        .expect("range");
    let mut heap_bytes = 0;
    for chunk in rows.nodes.chunks(10_000) {
        heap_bytes += chunk.iter().map(|node| node.size).sum::<u64>();
        spool
            .write(&SpoolRecord::Nodes {
                index: 0,
                rows: chunk.to_vec(),
            })
            .expect("nodes");
    }
    spool
        .write(&SpoolRecord::Edges {
            index: 0,
            rows: rows.edges,
        })
        .expect("edges");
    for address in rows.static_roots {
        spool
            .write(&SpoolRecord::StaticVars(vec![SpoolStaticVar {
                root_id: 0x500,
                object_id: address,
                type_id: 10,
                flags: 0,
                field_name: "field".into(),
            }]))
            .expect("statics");
    }
    spool.finish().expect("finish");
    let path = dir.path().join("t.briefcase");
    build_briefcase(&spool_path, &path, &info()).expect("build");
    let briefcase = Briefcase::open(&path).expect("open");
    (dir, briefcase, heap_bytes)
}

pub struct NodesAndEdges {
    nodes: Vec<SpoolNode>,
    edges: Vec<SpoolEdge>,
    static_roots: Vec<u64>,
}

impl NodesAndEdges {
    /// Two unreferenced `OrderView` objects beside a rooted `PriceFeed`: everything
    /// OrderView-typed is unreachable.
    pub fn lonely_pair() -> Self {
        Self {
            nodes: vec![
                node(0x1000, 100, 10, 0),
                node(0x2000, 40, 30, 0),
                node(0x3000, 40, 30, 0),
            ],
            edges: vec![],
            static_roots: vec![0x1000],
        }
    }
}

fn node(address: u64, size: u64, type_id: u64, edge_count: u64) -> SpoolNode {
    SpoolNode {
        address,
        size,
        type_id,
        edge_count,
    }
}

fn edge(target: u64) -> SpoolEdge {
    SpoolEdge {
        target,
        referencing_field_id: 0,
    }
}

/// The leak-pattern graph above; objects 0..=4 at addresses 0x1000..0x5000.
pub fn leak_briefcase() -> (tempfile::TempDir, Briefcase, u64) {
    build_from_spool(NodesAndEdges {
        nodes: vec![
            node(0x1000, 100, 10, 1),
            node(0x2000, 60, 20, 2),
            node(0x3000, 40, 30, 1),
            node(0x4000, 80, 40, 0),
            node(0x5000, 40, 30, 1),
        ],
        edges: vec![
            edge(0x2000),
            edge(0x3000),
            edge(0x5000),
            edge(0x4000),
            edge(0x4000),
        ],
        static_roots: vec![0x1000],
    })
}

/// The leak graph a capture later: one more OrderView subscribed (0x6000) with its
/// own OrderLine list (0x7000). Diffing the two must put `App.OrderView` on top of
/// the retained growth — the reference scenario's answer.
pub fn grown_leak_briefcase() -> (tempfile::TempDir, Briefcase, u64) {
    build_from_spool(NodesAndEdges {
        nodes: vec![
            node(0x1000, 100, 10, 1),
            node(0x2000, 60, 20, 3),
            node(0x3000, 40, 30, 1),
            node(0x4000, 80, 40, 0),
            node(0x5000, 40, 30, 1),
            node(0x6000, 40, 30, 1),
            node(0x7000, 80, 40, 0),
        ],
        edges: vec![
            edge(0x2000),
            edge(0x3000),
            edge(0x5000),
            edge(0x6000),
            edge(0x4000),
            edge(0x4000),
            edge(0x7000),
        ],
        static_roots: vec![0x1000],
    })
}

/// A root-anchored chain of `n` objects of `size` bytes each: idom[i] = i−1.
pub fn chain_briefcase(n: usize, size: u64) -> (tempfile::TempDir, Briefcase, u64) {
    let nodes: Vec<SpoolNode> = (0..n)
        .map(|i| {
            node(
                (i as u64 + 1) * 0x1000,
                size,
                10,
                if i + 1 == n { 0 } else { 1 },
            )
        })
        .collect();
    let edges: Vec<SpoolEdge> = (1..n).map(|i| edge((i as u64 + 1) * 0x1000)).collect();
    build_from_spool(NodesAndEdges {
        nodes,
        edges,
        static_roots: vec![0x1000],
    })
}
