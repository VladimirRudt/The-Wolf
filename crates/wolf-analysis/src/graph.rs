//! The reversed heap graph (referrers instead of references) as CSR. Both dominators
//! and the shortest-path-to-root BFS need it, so it is built once and shared; it also
//! becomes sidecar sections 102/103 (`docs/briefcase-format.md` §5).

use wolf_briefcase::Briefcase;

/// Reverse CSR over the object graph: `targets[offsets[i]..offsets[i + 1]]` are the
/// objects that reference object `i`. Mirrors the snapshot's forward CSR exactly (N
/// nodes, E edges, duplicates included), so the stored sections match the header.
#[derive(Debug, Clone)]
pub struct ReverseGraph {
    pub offsets: Vec<u64>,
    pub targets: Vec<u32>,
}

impl ReverseGraph {
    /// The referrers of object `i`.
    pub fn referrers(&self, i: usize) -> &[u32] {
        &self.targets[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }
}

/// Builds the reverse graph in two passes over the snapshot's CSR: count incoming
/// edges per object, prefix-sum into offsets, then walk every forward row filling the
/// reverse columns. O(N + E), no allocations past the three columns.
pub fn reverse_graph(briefcase: &Briefcase) -> ReverseGraph {
    let n = briefcase.object_count();
    let edge_offsets = briefcase.edge_offsets();
    let edge_targets = briefcase.edge_targets();

    let mut offsets: Vec<u64> = vec![0; n + 1];
    for &target in edge_targets {
        offsets[target as usize + 1] += 1;
    }
    for i in 1..=n {
        offsets[i] += offsets[i - 1];
    }

    let mut targets: Vec<u32> = vec![0; edge_targets.len()];
    let mut cursor: Vec<u64> = offsets.clone();
    let mut edge = 0;
    for source in 0..n {
        let row_end = edge_offsets[source + 1] as usize;
        while edge < row_end {
            let target = edge_targets[edge] as usize;
            targets[cursor[target] as usize] = source as u32;
            cursor[target] += 1;
            edge += 1;
        }
    }
    ReverseGraph { offsets, targets }
}

#[cfg(test)]
mod tests {
    // Covered through the dominator and BFS tests, which assert on exact graphs.
}
