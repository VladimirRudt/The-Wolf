//! Diffing two snapshots by type name (P2-8): count, shallow and retained deltas per
//! type. "What grew?" is the first question in a leak investigation — the reference
//! scenario's answer is OrderView on top.

use std::collections::{HashMap, HashSet};

use wolf_briefcase::Briefcase;

/// One type's delta between two snapshots. `a` is the earlier, `b` the later.
#[derive(Debug, Clone, PartialEq)]
pub struct TypeDiff {
    pub name: String,
    pub objects_a: u64,
    pub objects_b: u64,
    pub shallow_a: u64,
    pub shallow_b: u64,
    /// Per-side retained sums; `None` for a side with no analysis sidecar. See
    /// [`crate::TypeStats::retained_bytes`] for the shared-subtree caveat.
    pub retained_a: Option<u64>,
    pub retained_b: Option<u64>,
}

impl TypeDiff {
    pub fn objects_delta(&self) -> i64 {
        delta(self.objects_a, self.objects_b)
    }

    pub fn shallow_delta(&self) -> i64 {
        delta(self.shallow_a, self.shallow_b)
    }

    pub fn retained_delta(&self) -> Option<i64> {
        Some(delta(self.retained_a?, self.retained_b?))
    }
}

fn delta(a: u64, b: u64) -> i64 {
    // Heap numbers never approach 2^63; clamp defensively instead of wrapping.
    let a = a.min(i64::MAX as u64) as i64;
    let b = b.min(i64::MAX as u64) as i64;
    b - a
}

/// Aggregates one snapshot by type name: (objects, shallow bytes, retained bytes).
fn aggregate<'a>(
    briefcase: &'a Briefcase,
    retained: Option<&[u64]>,
) -> HashMap<&'a str, (u64, u64, u64)> {
    let mut by_name: HashMap<&str, (u64, u64, u64)> = HashMap::new();
    for i in 0..briefcase.object_count() {
        let entry = by_name
            .entry(briefcase.type_name(briefcase.obj_type()[i]))
            .or_default();
        entry.0 += 1;
        entry.1 += briefcase.size_of(i);
        if let Some(retained) = retained {
            entry.2 += retained[i];
        }
    }
    by_name
}

/// Aggregates each snapshot by type name and joins the two maps. `retained_*` are the
/// sidecars' per-object retained columns, when available. Rows come back in name
/// order; callers sort by the delta they care about.
pub fn diff(
    a: &Briefcase,
    b: &Briefcase,
    retained_a: Option<&[u64]>,
    retained_b: Option<&[u64]>,
) -> Vec<TypeDiff> {
    let stats_a = aggregate(a, retained_a);
    let stats_b = aggregate(b, retained_b);

    let names: HashSet<&str> = stats_a.keys().chain(stats_b.keys()).copied().collect();
    let mut rows: Vec<TypeDiff> = names
        .into_iter()
        .map(|name| {
            let (objects_a, shallow_a, retained_sum_a) =
                stats_a.get(name).copied().unwrap_or_default();
            let (objects_b, shallow_b, retained_sum_b) =
                stats_b.get(name).copied().unwrap_or_default();
            TypeDiff {
                name: name.to_owned(),
                objects_a,
                objects_b,
                shallow_a,
                shallow_b,
                retained_a: retained_a.map(|_| retained_sum_a),
                retained_b: retained_b.map(|_| retained_sum_b),
            }
        })
        .collect();
    rows.sort_by(|left, right| left.name.cmp(&right.name));
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::{grown_leak_briefcase, leak_briefcase};

    #[test]
    fn order_view_growth_tops_the_reference_diff() {
        let (_dir_a, a, _) = leak_briefcase();
        let (_dir_b, b, _) = grown_leak_briefcase();
        let analysis_a = crate::analyze(&a);
        let analysis_b = crate::analyze(&b);

        let rows = diff(
            &a,
            &b,
            Some(&analysis_a.retained),
            Some(&analysis_b.retained),
        );
        let view = rows
            .iter()
            .find(|row| row.name == "App.OrderView")
            .expect("view");
        assert_eq!(view.objects_delta(), 1);
        assert_eq!(view.shallow_delta(), 40);
        // The new OrderView retains its own OrderLine list; the shared list is still
        // retained by neither. 40+40+120 − (40+40) = 120.
        assert_eq!(view.retained_delta(), Some(120));

        // OrderView tops the growth — the reference scenario's answer (P2-8). Retained
        // first, then object count: the leak's root owner (PriceFeed) ties on retained
        // (it dominates the whole subtree), but its instances did not multiply.
        let top = rows
            .iter()
            .max_by_key(|row| {
                (
                    row.retained_delta().expect("both sides analyzed"),
                    row.objects_delta(),
                )
            })
            .expect("top");
        assert_eq!(top.name, "App.OrderView");
    }

    #[test]
    fn self_diff_is_all_zero_and_retained_sums_propagate() {
        let (_dir, briefcase, _) = leak_briefcase();
        let analysis = crate::analyze(&briefcase);
        let rows = diff(
            &briefcase,
            &briefcase,
            Some(&analysis.retained),
            Some(&analysis.retained),
        );
        assert!(rows.iter().all(|row| row.objects_delta() == 0));
        assert!(rows.iter().all(|row| row.shallow_delta() == 0));
        assert!(rows.iter().all(|row| row.retained_delta() == Some(0)));
        let view = rows
            .iter()
            .find(|row| row.name == "App.OrderView")
            .expect("view");
        // Two OrderViews, 40 bytes retained each (their shared list is not dominated).
        assert_eq!(view.retained_a, Some(80));
    }

    #[test]
    fn without_sidecars_retained_is_none() {
        let (_dir_a, a, _) = leak_briefcase();
        let (_dir_b, b, _) = grown_leak_briefcase();
        let rows = diff(&a, &b, None, None);
        assert!(rows.iter().all(|row| row.retained_delta().is_none()));
        let list = rows
            .iter()
            .find(|row| row.name == "App.OrderLine[]")
            .expect("list");
        assert_eq!(list.shallow_delta(), 80);
    }
}
