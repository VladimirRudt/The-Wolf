//! Path to root (P2-7): the reference chain that explains why an object is alive,
//! reconstructed from the sidecar's BFS parents. The answer to the reference
//! scenario's question — `root (static) → PriceFeed → handler list → OrderView`.

use wolf_briefcase::{Briefcase, Sidecar, VIRTUAL_ROOT};

/// One object on the chain.
#[derive(Debug, Clone, PartialEq)]
pub struct PathStep {
    pub object: u32,
    pub address: u64,
    pub type_name: String,
    pub shallow_bytes: u64,
}

/// The shortest reference chain keeping an object of a type alive.
#[derive(Debug, Clone, PartialEq)]
pub struct RootPath {
    /// The GC root kind anchoring the chain (`docs/briefcase-format.md` §2.3).
    pub root_kind: Option<u8>,
    /// Root-reachable object first, the target object last.
    pub steps: Vec<PathStep>,
}

/// Finds the shortest path to a GC root for the largest-shallow object of
/// `type_name`. `None` when the type is absent or every object of it is unreachable
/// (dropped edges can leave objects outside the reachable graph).
pub fn path_to_root(briefcase: &Briefcase, sidecar: &Sidecar, type_name: &str) -> Option<RootPath> {
    let parents = sidecar.bfs_parent();
    let roots = briefcase.roots();
    let obj_type = briefcase.obj_type();
    let rooted = |object: u32| {
        roots
            .binary_search_by_key(&object, |row| row.object)
            .is_ok()
    };

    // Every node on a BFS chain except the target itself was enqueued, so chains end
    // at root targets; the `rooted` check is validation, not discovery. A corrupted
    // parent column could cycle — bound the walk, then let the check reject it.
    let mut best: Option<(u32, u64)> = None;
    for (i, &type_index) in obj_type.iter().enumerate() {
        if briefcase.type_name(type_index) != type_name {
            continue;
        }
        let mut top = i as u32;
        let mut hops = 0;
        while parents[top as usize] != VIRTUAL_ROOT && hops < briefcase.object_count() {
            top = parents[top as usize];
            hops += 1;
        }
        if !rooted(top) {
            continue;
        }
        let shallow = briefcase.size_of(i);
        if best.is_none_or(|(_, largest)| shallow > largest) {
            best = Some((i as u32, shallow));
        }
    }
    let (target, _) = best?;

    let mut chain = vec![target];
    while parents[*chain.last().expect("target") as usize] != VIRTUAL_ROOT {
        chain.push(parents[*chain.last().expect("target") as usize]);
    }
    chain.reverse();
    let root_kind = roots
        .binary_search_by_key(&chain[0], |row| row.object)
        .ok()
        .map(|row| roots[row].kind);
    Some(RootPath {
        root_kind,
        steps: chain
            .into_iter()
            .map(|object| PathStep {
                object,
                address: briefcase.obj_address()[object as usize],
                type_name: briefcase
                    .type_name(briefcase.obj_type()[object as usize])
                    .to_owned(),
                shallow_bytes: briefcase.size_of(object as usize),
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{NodesAndEdges, build_from_spool, leak_briefcase};
    use crate::write_analysis;

    #[test]
    fn the_static_event_chain_surfaces() {
        let (_dir, briefcase, _) = leak_briefcase();
        let sidecar_path = _dir.path().join("t.briefcase.analysis");
        write_analysis(&briefcase, &sidecar_path).expect("analyze");
        let sidecar = Sidecar::open(&sidecar_path).expect("open");

        let path = path_to_root(&briefcase, &sidecar, "App.OrderView").expect("path");
        assert_eq!(path.root_kind, Some(wolf_briefcase::ROOT_STATIC));
        let chain: Vec<&str> = path
            .steps
            .iter()
            .map(|step| step.type_name.as_str())
            .collect();
        assert_eq!(chain, ["App.PriceFeed", "App.Handler[]", "App.OrderView"]);
        assert_eq!(path.steps[0].address, 0x1000);
        assert_eq!(path.steps[2].address, 0x3000);
    }

    #[test]
    fn absent_or_unreachable_types_have_no_path() {
        let (_dir, briefcase, _) = leak_briefcase();
        let sidecar_path = _dir.path().join("t.briefcase.analysis");
        write_analysis(&briefcase, &sidecar_path).expect("analyze");
        let sidecar = Sidecar::open(&sidecar_path).expect("open");
        assert!(path_to_root(&briefcase, &sidecar, "App.Missing").is_none());

        // One rooted node, one unreferenced node of the same type: unreachable → None.
        let (_dir2, briefcase2, _) = build_from_spool(NodesAndEdges::lonely_pair());
        let sidecar_path2 = _dir2.path().join("t.briefcase.analysis");
        write_analysis(&briefcase2, &sidecar_path2).expect("analyze");
        let sidecar2 = Sidecar::open(&sidecar_path2).expect("open");
        assert!(path_to_root(&briefcase2, &sidecar2, "App.OrderView").is_none());
    }
}
