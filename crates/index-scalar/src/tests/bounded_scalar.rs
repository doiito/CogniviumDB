use super::*;

fn build() -> ScalarIndex {
    let index = ScalarIndex::empty(descriptor(ProviderId::parse("scalar").unwrap()));
    let mut deltas = Vec::new();
    for (value, prefix) in [
        ("中文丙", "z"),
        ("中文乙", "m"),
        ("中文甲", "a"),
        ("外", "x"),
    ] {
        for i in 0..64 {
            deltas.push(delta(
                1,
                "a",
                &format!("{prefix}{i:03}"),
                &[("name", value)],
            ));
        }
    }
    deltas.push(delta(1, "b", "000", &[("name", "中文甲")]));
    index.apply(&deltas).unwrap();
    index
}

#[test]
fn range_and_prefix_match_full_sort_for_interleaved_keys_and_tight_budgets() {
    let index = build();
    for limit in [0, 1, 3, 63, 65, 190, 192, 193, usize::MAX] {
        let tenant = TenantId::parse("a").unwrap();
        let queries = [
            IndexQuery::Range {
                tenant: tenant.clone(),
                field: "name".into(),
                lower: Some(string("中文")),
                upper: Some(string("外")),
                include_lower: true,
                include_upper: false,
                limit,
                snapshot: CommitSeq(1),
            },
            IndexQuery::Prefix {
                tenant,
                field: "name".into(),
                prefix: "中文".into(),
                limit,
                snapshot: CommitSeq(1),
            },
        ];
        let mut expected = ["z", "m", "a"]
            .into_iter()
            .flat_map(|p| (0..64).map(move |i| format!("{p}{i:03}")))
            .collect::<Vec<_>>();
        expected.sort();
        expected.truncate(limit);
        for query in queries {
            let mut funded =
                ResourceBudget::new(expected.len(), 0, Deadline::after(Duration::from_secs(1)));
            let result = index.search(&query, &mut funded).unwrap();
            assert_eq!(funded.remaining_candidates(), 0);
            assert_eq!(
                result
                    .scores
                    .iter()
                    .map(|s| s.id.as_str())
                    .collect::<Vec<_>>(),
                expected
            );
            if !expected.is_empty() {
                let mut short = ResourceBudget::new(
                    expected.len() - 1,
                    0,
                    Deadline::after(Duration::from_secs(1)),
                );
                assert_eq!(
                    index.search(&query, &mut short).unwrap_err().code,
                    "BUDGET_EXCEEDED"
                );
                assert_eq!(short.remaining_candidates(), expected.len() - 1);
            }
        }
    }
}

#[test]
fn smallest_global_ids_can_arrive_in_the_last_value_and_change_after_deletion() {
    let index = build();
    let query = |snapshot| IndexQuery::Range {
        tenant: TenantId::parse("a").unwrap(),
        field: "name".into(),
        lower: Some(string("中文")),
        upper: Some(string("中文甲")),
        include_lower: false,
        include_upper: true,
        limit: 2,
        snapshot: CommitSeq(snapshot),
    };
    let mut deletes = Vec::new();
    for prefix in ["a", "m"] {
        for i in 0..64 {
            let mut row = delta(2, "a", &format!("{prefix}{i:03}"), &[]);
            row.operation = DeltaOperation::Delete;
            deletes.push(row);
        }
    }
    assert_eq!(
        index.search(&query(1), &mut budget()).unwrap().scores[0]
            .id
            .as_str(),
        "a000"
    );
    index.apply(&deletes).unwrap();
    assert_eq!(
        index.search(&query(1), &mut budget()).unwrap_err().code,
        "HISTORICAL_SNAPSHOT_UNSUPPORTED"
    );
    assert_eq!(
        index.search(&query(2), &mut budget()).unwrap().scores[0]
            .id
            .as_str(),
        "z000"
    );
    index.verify().unwrap();
}
