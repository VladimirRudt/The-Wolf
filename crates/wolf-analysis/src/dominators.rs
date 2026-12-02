//! Dominators and retained sizes (P2-6): Cooper–Harvey–Kennedy ("A Simple, Fast
//! Dominance Algorithm") over the heap graph — reverse postorder from the root set,
//! then iterate the idom fixpoint. All flat arrays; each iteration is O(N + E) and
//! convergence takes a couple of passes, so a 5M-object heap stays in seconds
//! (Lengauer–Tarjan can replace it later if profiling says so).

use wolf_briefcase::{Briefcase, VIRTUAL_ROOT};

use crate::graph::ReverseGraph;

/// The dominator tree and retained sizes of one snapshot. `idom[i]` is the immediate
/// dominator of object `i`; [`VIRTUAL_ROOT`] when only GC roots dominate it (it is
/// directly reachable) or when no root can reach it — possible when the capture
/// dropped edges. Unreachable objects report their shallow size as retained.
#[derive(Debug)]
pub struct Dominators {
    pub idom: Vec<u32>,
    pub retained: Vec<u64>,
}

/// Computes the dominator tree and per-object retained sizes.
pub fn dominators(briefcase: &Briefcase, rev: &ReverseGraph) -> Dominators {
    let n = briefcase.object_count();
    let roots = briefcase.roots();

    // Which objects the roots point at directly (a predecessor column the reverse
    // graph does not carry: the virtual root's edges).
    let mut root_target: Vec<bool> = vec![false; n];
    for root in roots {
        root_target[root.object as usize] = true;
    }

    // Reverse postorder from the root set over the forward CSR, iterative: a deep
    // heap chain must not overflow a call stack. `rpo_of` doubles as the visited
    // marker during the DFS and holds RPO positions afterwards.
    let edge_offsets = briefcase.edge_offsets();
    let edge_targets = briefcase.edge_targets();
    let mut rpo_of: Vec<u32> = vec![u32::MAX; n];
    let mut postorder: Vec<u32> = Vec::with_capacity(n);
    let mut stack: Vec<(u32, usize)> = Vec::new();
    for root in roots {
        let start = root.object;
        if rpo_of[start as usize] != u32::MAX {
            continue;
        }
        rpo_of[start as usize] = 0;
        stack.push((start, edge_offsets[start as usize] as usize));
        while let Some(&mut (node, ref mut cursor)) = stack.last_mut() {
            let row_end = edge_offsets[node as usize + 1] as usize;
            if *cursor < row_end {
                let child = edge_targets[*cursor];
                *cursor += 1;
                if rpo_of[child as usize] == u32::MAX {
                    rpo_of[child as usize] = 0;
                    stack.push((child, edge_offsets[child as usize] as usize));
                }
            } else {
                postorder.push(node);
                stack.pop();
            }
        }
    }
    // Position 0 is the virtual root; real nodes get positions ≥ 1.
    let rpo: Vec<u32> = std::iter::once(VIRTUAL_ROOT)
        .chain(postorder.iter().rev().copied())
        .collect();
    for (position, &node) in rpo.iter().enumerate().skip(1) {
        rpo_of[node as usize] = position as u32;
    }
    let position = |node: u32| -> u32 {
        if node == VIRTUAL_ROOT {
            0
        } else {
            rpo_of[node as usize]
        }
    };

    // The CHK fixpoint. Walk in RPO order; "processed" = earlier in RPO. A reachable
    // node's predecessors include the DFS entry edge, which is processed, so a
    // candidate always exists; roots count as predecessors via the virtual root.
    let mut idom: Vec<u32> = vec![VIRTUAL_ROOT; n];
    let mut processed: Vec<bool> = vec![false; n];
    let mut changed = true;
    while changed {
        changed = false;
        processed.fill(false);
        for &w in rpo.iter().skip(1) {
            let mut candidate: Option<u32> = None;
            for &predecessor in rev.referrers(w as usize) {
                if processed[predecessor as usize] {
                    candidate = Some(match candidate {
                        None => predecessor,
                        Some(current) => intersect(current, predecessor, &idom, &position),
                    });
                }
            }
            if root_target[w as usize] {
                candidate = Some(match candidate {
                    None => VIRTUAL_ROOT,
                    Some(current) => intersect(current, VIRTUAL_ROOT, &idom, &position),
                });
            }
            let new_idom =
                candidate.expect("an RPO node's DFS entry edge is always a processed predecessor");
            if idom[w as usize] != new_idom {
                idom[w as usize] = new_idom;
                changed = true;
            }
            processed[w as usize] = true;
        }
    }

    // Retained sizes, accumulated bottom-up: a dominator always precedes its subtree
    // in RPO, so descending RPO adds each subtree into its parent exactly once.
    // Unreachable nodes never entered the RPO; they keep their shallow size.
    let mut retained: Vec<u64> = (0..n).map(|i| briefcase.size_of(i)).collect();
    for &w in rpo.iter().skip(1).rev() {
        let parent = idom[w as usize];
        if parent != VIRTUAL_ROOT {
            retained[parent as usize] += retained[w as usize];
        }
    }

    Dominators { idom, retained }
}

/// The closest common dominator of two nodes: walk both idom chains up by RPO
/// position until they meet (the virtual root's position is the bottom, so the walk
/// always terminates).
fn intersect(left: u32, right: u32, idom: &[u32], position: &impl Fn(u32) -> u32) -> u32 {
    let (mut left, mut right) = (left, right);
    while position(left) != position(right) {
        while position(left) > position(right) {
            left = idom[left as usize];
        }
        while position(right) > position(left) {
            right = idom[right as usize];
        }
    }
    left
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reverse_graph;
    use crate::testutil::{chain_briefcase, leak_briefcase};

    #[test]
    fn dominators_on_the_leak_graph() {
        // 0 PriceFeed → 1 Handler[] → 2,4 OrderView → 3 OrderLine[] (shared diamond)
        let (_dir, briefcase, _) = leak_briefcase();
        let rev = reverse_graph(&briefcase);
        let analysis = dominators(&briefcase, &rev);

        assert_eq!(analysis.idom, [VIRTUAL_ROOT, 0, 1, 1, 1]);
        // Shallow sizes: 100, 60, 40, 80, 40.
        // 3 is shared by 2 and 4, so it is retained by neither — 1 dominates it.
        assert_eq!(analysis.retained, [320, 220, 40, 80, 40]);
    }

    #[test]
    fn a_long_chain_is_linear_work() {
        // 100k objects: idom[i] = i-1, retained[i] = the whole tail below it.
        let (_dir, briefcase, _) = chain_briefcase(100_000, 24);
        let rev = reverse_graph(&briefcase);
        let analysis = dominators(&briefcase, &rev);
        let n = 100_000u64;
        assert_eq!(analysis.idom[0], VIRTUAL_ROOT);
        assert_eq!(analysis.idom[n as usize - 1], n as u32 - 2);
        assert_eq!(analysis.retained[0], n * 24);
        assert_eq!(analysis.retained[n as usize - 1], 24);
    }

    /// The P2-6 scale check: a 5M-object chain analyzes in seconds. Ignored by
    /// default (heavy); run with `cargo test -p wolf-analysis --release -- --ignored`.
    #[test]
    #[ignore]
    fn five_million_objects_in_reasonable_time() {
        let (_dir, briefcase, _) = chain_briefcase(5_000_000, 24);
        let started = std::time::Instant::now();
        let rev = reverse_graph(&briefcase);
        let analysis = dominators(&briefcase, &rev);
        let elapsed = started.elapsed();
        println!("5M objects analyzed in {elapsed:.2?}");
        assert_eq!(analysis.retained[0], 5_000_000 * 24);
        assert!(
            elapsed < std::time::Duration::from_secs(60),
            "5M-object analysis took {elapsed:.2?}"
        );
    }
}
