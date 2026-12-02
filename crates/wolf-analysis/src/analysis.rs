//! Computing and writing the full analysis product (`docs/briefcase-format.md` §5):
//! reverse graph, dominators + retained sizes, and BFS parents. Dominators and the
//! BFS share the reverse-graph build, so they are computed together; everything lands
//! in one sidecar, one atomic write.

use std::io;
use std::path::{Path, PathBuf};

use wolf_briefcase::{Briefcase, ContainerCounts, write_sidecar};

use crate::{bfs_parents, dominators, reverse_graph};

/// The five sidecar columns, computed together.
#[derive(Debug)]
pub struct Analysis {
    /// Reverse CSR offsets (sidecar section 102).
    pub rev_offsets: Vec<u64>,
    /// Reverse CSR targets — the referrers (section 103).
    pub rev_targets: Vec<u32>,
    /// Immediate dominator per object (section 100).
    pub idom: Vec<u32>,
    /// Retained size per object (section 101).
    pub retained: Vec<u64>,
    /// Shortest-path-to-root parent per object (section 104).
    pub bfs_parent: Vec<u32>,
}

/// Computes all sidecar columns for one snapshot.
pub fn analyze(briefcase: &Briefcase) -> Analysis {
    let rev = reverse_graph(briefcase);
    let dominators = dominators(briefcase, &rev);
    let bfs_parent = bfs_parents(briefcase);
    Analysis {
        rev_offsets: rev.offsets,
        rev_targets: rev.targets,
        idom: dominators.idom,
        retained: dominators.retained,
        bfs_parent,
    }
}

/// `<name>.briefcase.analysis` (`docs/briefcase-format.md` §5).
pub fn sidecar_path(briefcase_path: &Path) -> PathBuf {
    let mut name = briefcase_path.as_os_str().to_owned();
    name.push(".analysis");
    PathBuf::from(name)
}

/// Computes the analysis and writes it to the sidecar at `out` (via `<out>.tmp` +
/// atomic rename). Returns the sidecar's size in bytes.
pub fn write_analysis(briefcase: &Briefcase, out: &Path) -> io::Result<u64> {
    let analysis = analyze(briefcase);
    write_sidecar(
        out,
        &ContainerCounts {
            objects: briefcase.object_count() as u64,
            edges: briefcase.edge_targets().len() as u64,
            roots: 0,
            types: 0,
        },
        &analysis.idom,
        &analysis.retained,
        &analysis.rev_offsets,
        &analysis.rev_targets,
        &analysis.bfs_parent,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::leak_briefcase;
    use wolf_briefcase::{Sidecar, VIRTUAL_ROOT};

    #[test]
    fn the_written_sidecar_roundtrips() {
        let (_dir, briefcase, _) = leak_briefcase();
        let out = _dir.path().join("t.briefcase.analysis");
        let bytes = write_analysis(&briefcase, &out).expect("write");
        assert_eq!(bytes, std::fs::metadata(&out).expect("stat").len());

        let sidecar = Sidecar::open(&out).expect("open");
        assert_eq!(sidecar.object_count(), briefcase.object_count());
        assert_eq!(sidecar.idom(), [VIRTUAL_ROOT, 0, 1, 1, 1]);
        assert_eq!(sidecar.retained(), [320, 220, 40, 80, 40]);
        assert_eq!(sidecar.bfs_parent(), [VIRTUAL_ROOT, 0, 1, 2, 1]);
        // Reverse of forward rows {0:[1], 1:[2,4], 2:[3], 3:[], 4:[3]}:
        // referrers 0:[], 1:[0], 2:[1], 3:[2,4], 4:[1].
        assert_eq!(sidecar.referrers(1), [0].as_slice());
        assert_eq!(sidecar.referrers(3), [2, 4].as_slice());
        assert_eq!(sidecar.rev_offsets().len(), 6);
        assert_eq!(sidecar.rev_targets().len(), 5);
    }
}
