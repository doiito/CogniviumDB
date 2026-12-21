use cognivium_query::{
    AccessConstraint, AccessMethod, AccessPathCandidate, BoundQuery, BuiltinCostPlanner,
    EntityKind, LogicalPlan, PhysicalOperator, PhysicalPlanner, QueryStatistics, StatisticsSource,
    compile,
};
use std::collections::BTreeMap;

fn fixture(n: u32) -> (BoundQuery, LogicalPlan, QueryStatistics) {
    let conditions = (0..n)
        .map(|i| format!("r.attr.k{i} = 'hit'"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let (query, logical) = compile(
        &format!("MATCH (r:Resource) WHERE {conditions} RETURN r.id LIMIT 1"),
        &BTreeMap::new(),
        9,
        1,
        10,
    )
    .unwrap();
    let statistics = QueryStatistics {
        snapshot: 9,
        fresh: true,
        source: StatisticsSource::IncrementalCatalog,
        claim_rows: 0,
        resource_rows: 1000,
        evidence_rows: 0,
        left_filtered_rows: 1,
        right_filtered_rows: 0,
        average_degree_milli: 0,
        index_watermark: 9,
        access_paths: (0..n)
            .map(|ordinal| AccessPathCandidate {
                method: AccessMethod::ExactLookup,
                entity: EntityKind::Resource,
                alias: "r".into(),
                constraint: AccessConstraint::Predicate { ordinal },
                estimated_rows: 1000,
                estimated_cost: 4,
                watermark: 9,
            })
            .collect(),
        relationship_seeks: Vec::new(),
    };
    (query, logical, statistics)
}

#[test]
fn shortlist_keeps_low_total_cost_even_when_last_and_more_expensive_to_seek() {
    let (query, logical, mut statistics) = fixture(17);
    let last = statistics.access_paths.last_mut().unwrap();
    last.estimated_rows = 1;
    last.estimated_cost = 7;
    let expected = last.constraint.clone();
    let best = BuiltinCostPlanner
        .plan(&query, &logical, &statistics)
        .unwrap();
    assert_eq!(best.operators[0], PhysicalOperator::ExactIndexLookup);
    assert_eq!(best.access_paths[0].constraint, expected);
    statistics.access_paths.reverse();
    let mut stale = statistics.access_paths[1].clone();
    stale.watermark = 8;
    stale.estimated_cost = 0;
    stale.estimated_rows = 0;
    statistics.access_paths.push(stale);
    statistics
        .access_paths
        .push(statistics.access_paths[0].clone());
    assert_eq!(
        best,
        BuiltinCostPlanner
            .plan(&query, &logical, &statistics)
            .unwrap()
    );
}

#[test]
fn intersection_wins_after_shortlisting_and_ties_follow_constraint_order() {
    let (query, logical, mut statistics) = fixture(20);
    for path in &mut statistics.access_paths[16..] {
        path.estimated_rows = 200;
    }
    let best = BuiltinCostPlanner
        .plan(&query, &logical, &statistics)
        .unwrap();
    assert_eq!(best.operators[0], PhysicalOperator::CandidateIntersect);
    assert_eq!(best.access_paths.len(), 3);
    for (path, ordinal) in best.access_paths.iter().zip(16..19) {
        assert_eq!(path.constraint, AccessConstraint::Predicate { ordinal });
    }
    statistics.access_paths.rotate_left(18);
    assert_eq!(
        best,
        BuiltinCostPlanner
            .plan(&query, &logical, &statistics)
            .unwrap()
    );
}

#[test]
fn saturated_candidates_do_not_displace_a_cheap_path_or_force_a_scan_on_zero_rows() {
    let (query, logical, mut statistics) = fixture(16);
    for path in &mut statistics.access_paths {
        path.estimated_rows = u64::MAX;
        path.estimated_cost = u64::MAX;
    }
    statistics.access_paths[3].estimated_cost = 3;
    statistics.access_paths[3].estimated_rows = 0;
    let best = BuiltinCostPlanner
        .plan(&query, &logical, &statistics)
        .unwrap();
    assert_eq!(best.access_paths.len(), 1);
    assert_eq!(
        best.access_paths[0].constraint,
        AccessConstraint::Predicate { ordinal: 3 }
    );
    statistics.resource_rows = 0;
    assert!(
        BuiltinCostPlanner
            .plan(&query, &logical, &statistics)
            .unwrap()
            .access_paths
            .is_empty()
    );
}

// Independent subset enumeration for the existing v1 costs. Compare raw winners
// before cardinality quantization can collapse different estimates into a tie.
#[test]
fn bounded_planning_agrees_with_exhaustive_subsets() {
    for n in 1..=8 {
        let (query, logical, mut statistics) = fixture(n);
        for seed in 0..32u64 {
            for (i, path) in statistics.access_paths.iter_mut().enumerate() {
                path.estimated_rows = (seed * 17 + i as u64 * 173) % 1001;
                path.estimated_cost = (seed * 43 + i as u64 * 7) % 50;
            }
            let mut best = (4000, 0, vec![]);
            for mask in 1u32..(1 << n) {
                if mask.count_ones() > 3 {
                    continue;
                }
                let ordinals: Vec<_> = (0..n).filter(|i| mask & (1 << i) != 0).collect();
                let mut rows = 1000u64;
                let mut inputs = 0;
                let mut cost = 0;
                for &i in &ordinals {
                    let candidate = &statistics.access_paths[i as usize];
                    rows = (rows * candidate.estimated_rows).div_ceil(1000);
                    inputs += candidate.estimated_rows;
                    cost += candidate.estimated_cost;
                }
                if ordinals.len() > 1 {
                    cost += 8 + inputs.div_ceil(16);
                }
                best = best.min((cost + rows * 4, ordinals.len(), ordinals));
            }
            let plan = BuiltinCostPlanner
                .plan(&query, &logical, &statistics)
                .unwrap();
            let actual = plan
                .access_paths
                .iter()
                .map(|path| match path.constraint {
                    AccessConstraint::Predicate { ordinal } => ordinal,
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, best.2, "n={n}, seed={seed}");
        }
    }
}
