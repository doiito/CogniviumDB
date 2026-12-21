use super::*;

const INTERSECTION_INPUT_DIVISOR: u64 = 16;
const INTERSECTION_FIXED_COST: u64 = 8;
const MAX_COMPOSABLE_ACCESS_PATHS: usize = 3;
const MAX_ACCESS_CANDIDATES: usize = 16;

pub(super) struct AccessChoice {
    pub(super) paths: Vec<SelectedAccessPath>,
    pub(super) estimated_cost: u64,
}

pub(super) fn select_access_paths(
    query: &BoundQuery,
    statistics: &QueryStatistics,
    entity: EntityKind,
    alias: &str,
    authority_rows: u64,
) -> Option<AccessChoice> {
    let mut candidates: Vec<_> = statistics
        .access_paths
        .iter()
        .filter(|candidate| access_candidate_matches(query, candidate, entity, alias))
        .collect();
    candidates.sort_unstable_by_key(|candidate| {
        (
            &candidate.constraint,
            candidate.estimated_cost,
            candidate.estimated_rows,
            candidate.method,
            candidate.alias.as_str(),
            std::cmp::Reverse(candidate.watermark),
        )
    });
    candidates.dedup_by(|left, right| left.constraint == right.constraint);

    // Keep the cheapest standalone accesses, including the cost of checking
    // their hits against authority. A late predicate may be the only rare one.
    if candidates.len() > MAX_ACCESS_CANDIDATES {
        candidates.select_nth_unstable_by_key(MAX_ACCESS_CANDIDATES, |path| {
            (standalone_cost(path), path.method, &path.constraint)
        });
        candidates.truncate(MAX_ACCESS_CANDIDATES);
    }
    // Each constraint is unique. The sorted indices therefore give exactly
    // the same lexicographic tie-break as (method, constraint) sequences.
    candidates.sort_unstable_by_key(|path| (path.method, &path.constraint));
    let mut best = None;
    let mut consider = |indices: [usize; MAX_COMPOSABLE_ACCESS_PATHS], len| {
        let paths = indices.map(|i| candidates[i]);
        let key = (cost(&paths[..len], authority_rows), len, indices);
        if best.is_none_or(|old| key < old) {
            best = Some(key);
        }
    };
    for a in 0..candidates.len() {
        consider([a, 0, 0], 1);
        for b in a + 1..candidates.len() {
            consider([a, b, 0], 2);
            for c in b + 1..candidates.len() {
                consider([a, b, c], 3);
            }
        }
    }
    let (estimated_cost, len, indices) = best?;
    let paths = indices[..len]
        .iter()
        .map(|&i| {
            let path = candidates[i];
            SelectedAccessPath {
                method: path.method,
                entity: path.entity,
                alias: path.alias.clone(),
                constraint: path.constraint.clone(),
                estimated_rows: quantize_cardinality(path.estimated_rows),
                estimated_cost: quantize_cardinality(path.estimated_cost),
                watermark: path.watermark,
            }
        })
        .collect();
    Some(AccessChoice {
        paths,
        estimated_cost,
    })
}

fn standalone_cost(path: &AccessPathCandidate) -> u64 {
    path.estimated_cost
        .saturating_add(path.estimated_rows.saturating_mul(AUTHORITY_ROW_COST))
}

fn cost(paths: &[&AccessPathCandidate], authority_rows: u64) -> u64 {
    let estimated_rows = estimate_intersection_rows(paths, authority_rows);
    let lookup_cost = paths
        .iter()
        .fold(0_u64, |cost, path| cost.saturating_add(path.estimated_cost));
    let intersection_cost = if paths.len() == 1 {
        0
    } else {
        paths
            .iter()
            .fold(0_u64, |rows, path| rows.saturating_add(path.estimated_rows))
            .div_ceil(INTERSECTION_INPUT_DIVISOR)
            .saturating_add(INTERSECTION_FIXED_COST)
    };
    lookup_cost
        .saturating_add(intersection_cost)
        .saturating_add(estimated_rows.saturating_mul(AUTHORITY_ROW_COST))
}

fn estimate_intersection_rows(paths: &[&AccessPathCandidate], authority_rows: u64) -> u64 {
    if paths.is_empty() || authority_rows == 0 {
        return 0;
    }
    let mut estimate = authority_rows as u128;
    for path in paths {
        estimate = estimate
            .saturating_mul(path.estimated_rows as u128)
            .div_ceil(authority_rows as u128);
    }
    let minimum = paths
        .iter()
        .map(|path| path.estimated_rows)
        .min()
        .unwrap_or_default();
    u64::try_from(estimate).unwrap_or(u64::MAX).min(minimum)
}
