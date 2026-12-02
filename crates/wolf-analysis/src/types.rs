//! Per-type aggregates (P2-5): object count and shallow bytes per type, plus retained
//! bytes when dominators ran. These are the small result tables the rest of the system
//! queries instead of walking heap files (`docs/architecture.md` §4); the sums match
//! the build's counts exactly (P2-2), which is the cross-check.

use wolf_briefcase::Briefcase;

/// The aggregates of one type in one snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct TypeStats {
    pub name: String,
    pub objects: u64,
    pub shallow_bytes: u64,
    /// Bytes retained by the type's objects — the sum of per-object retained sizes,
    /// which double-counts shared subtrees (a dominator tree column is per object, not
    /// per type). `None` when no analysis sidecar exists.
    pub retained_bytes: Option<u64>,
}

/// Aggregates every object by its type. `retained` is the sidecar's per-object
/// retained column, when available. Types with no objects are skipped; the rows are
/// in type-index order (callers sort for display).
pub fn type_stats(briefcase: &Briefcase, retained: Option<&[u64]>) -> Vec<TypeStats> {
    let types = briefcase.type_count();
    let mut objects: Vec<u64> = vec![0; types];
    let mut shallow: Vec<u64> = vec![0; types];
    let mut retained_bytes: Option<Vec<u64>> = retained.map(|_| vec![0; types]);
    let obj_type = briefcase.obj_type();
    for i in 0..briefcase.object_count() {
        let t = obj_type[i] as usize;
        objects[t] += 1;
        shallow[t] += briefcase.size_of(i);
        if let (Some(column), Some(retained)) = (&mut retained_bytes, retained) {
            column[t] += retained[i];
        }
    }
    objects
        .iter()
        .zip(&shallow)
        .enumerate()
        .filter(|&(_, (&count, _))| count > 0)
        .map(|(t, (&count, &bytes))| TypeStats {
            name: briefcase.type_name(t as u32).to_owned(),
            objects: count,
            shallow_bytes: bytes,
            retained_bytes: retained_bytes.as_ref().map(|column| column[t]),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::leak_briefcase;

    #[test]
    fn per_type_sums_match_the_build_counts() {
        let (_dir, briefcase, heap_bytes) = leak_briefcase();
        let stats = type_stats(&briefcase, None);
        let objects: u64 = stats.iter().map(|row| row.objects).sum();
        let shallow: u64 = stats.iter().map(|row| row.shallow_bytes).sum();
        assert_eq!(objects, briefcase.object_count() as u64);
        assert_eq!(shallow, heap_bytes);
        assert!(stats.iter().all(|row| row.retained_bytes.is_none()));
    }
}
