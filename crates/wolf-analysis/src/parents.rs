//! Shortest-path-to-root parents (P2-7): a BFS from the root set over the forward
//! graph gives every reachable object its referrer one step closer to a GC root.
//! Walking the chain answers "why is this object alive?" — the reference scenario's
//! static-event chain shows up as root → PriceFeed → handler list → OrderView.

use std::collections::VecDeque;

use wolf_briefcase::{Briefcase, VIRTUAL_ROOT};

/// `parent[i]` = the referrer of `i` one step closer to a GC root. [`VIRTUAL_ROOT`]
/// for objects a root points at directly (their path has length 1) and for objects no
/// root can reach. This becomes sidecar section 104 (`docs/briefcase-format.md` §5).
pub fn bfs_parents(briefcase: &Briefcase) -> Vec<u32> {
    let n = briefcase.object_count();
    let mut parent: Vec<u32> = vec![VIRTUAL_ROOT; n];
    let mut visited: Vec<bool> = vec![false; n];
    let mut queue: VecDeque<u32> = VecDeque::new();
    // Root targets are the frontier; their parent is the virtual root by definition.
    for root in briefcase.roots() {
        let target = root.object;
        if !visited[target as usize] {
            visited[target as usize] = true;
            queue.push_back(target);
        }
    }
    while let Some(node) = queue.pop_front() {
        for &child in briefcase.refs(node as usize) {
            if !visited[child as usize] {
                visited[child as usize] = true;
                parent[child as usize] = node;
                queue.push_back(child);
            }
        }
    }
    parent
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::leak_briefcase;

    #[test]
    fn parents_on_the_leak_graph() {
        // 0 PriceFeed → 1 Handler[] → 2,4 OrderView → 3 OrderLine[] (shared diamond)
        let (_dir, briefcase, _) = leak_briefcase();
        let parents = bfs_parents(&briefcase);
        // 0 is statically rooted; 3's shortest referrer is 2 (BFS order over the
        // diamond — either shortest parent is correct, this asserts the concrete one).
        assert_eq!(parents, [VIRTUAL_ROOT, 0, 1, 2, 1]);
    }
}
