//! The analysis engine (roadmap P2-5..P2-8): per-type stats, dominators and retained
//! size, path to root, and snapshot diffs over `.briefcase` files. Everything works on
//! the memory-mapped columns of [`wolf_briefcase::Briefcase`]; the heavy results
//! (idom, retained, reverse graph, bfs parents) persist as a `.briefcase.analysis`
//! sidecar (`docs/briefcase-format.md` §5), small results (per-type tables) go to
//! DuckDB.
//!
//! The engine never collects; the host and the CLI hand it files (`docs/architecture.md` §2).

mod analysis;
mod diff;
mod dominators;
mod graph;
mod parents;
mod path;
mod situation;
#[cfg(test)]
pub(crate) mod testutil;
mod types;

pub use analysis::{Analysis, analyze, sidecar_path, write_analysis};
pub use diff::{TypeDiff, diff};
pub use dominators::{Dominators, dominators};
pub use graph::{ReverseGraph, reverse_graph};
pub use parents::bfs_parents;
pub use path::{PathStep, RootPath, path_to_root};
pub use situation::{
    ActivityFact, GcFact, HeapFact, ProcessFact, SituationInput, SnapshotFact, TypeFact, situation,
};
pub use types::{TypeStats, type_stats};
