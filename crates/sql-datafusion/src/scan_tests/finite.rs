use super::*;

fn finite(name: &str, rows: &[Option<&str>]) -> Table {
    let ids = Arc::new(StringArray::from(rows.to_vec())) as ArrayRef;
    let inputs = RecordBatch::try_from_iter([("fact_id", ids)]).unwrap();
    Table::new(name, inputs.schema(), vec![inputs]).with_join_key("fact_id")
}

async fn three(
    sql: &str,
    left: &[Option<&str>],
    right: &[Option<&str>],
    expected: i64,
) -> Vec<Predicate> {
    let probe = Arc::new(FilterProbe::default());
    for enabled in [false, true] {
        let mut target = Table::snapshot("facts", batch(0, 0).schema(), probe.clone());
        if enabled {
            target = target.with_join_key("id");
        }
        probe.filters.lock().unwrap().clear();
        let out = query(
            sql,
            vec![finite("hits", left), finite("evidence", right), target],
            Limits::default(),
        )
        .await
        .unwrap();
        assert_eq!(integer_at(&out), expected, "{sql}, enabled={enabled}");
    }
    probe.filters.lock().unwrap().clone()
}

#[tokio::test]
async fn intersect_only_proven_join_memberships() {
    let hits = [
        Some("key-0"),
        Some("key-7"),
        Some("key-1"),
        None,
        Some("key-7"),
    ];
    let evidence = [
        Some("key-1"),
        Some("key-8"),
        Some("key-7"),
        Some("key-7"),
        None,
    ];
    let want = Predicate {
        field: "id".to_owned(),
        condition: Condition::In(vec![
            Literal::Text("key-1".into()),
            Literal::Text("key-7".into()),
        ]),
    };
    for sql in [
        "SELECT count(*) FROM hits h JOIN evidence e ON h.fact_id=e.fact_id JOIN facts f ON f.id=h.fact_id AND e.fact_id=f.id",
        "SELECT count(*) FROM evidence e JOIN hits h ON e.fact_id=h.fact_id JOIN facts f ON h.fact_id=f.id AND f.id=e.fact_id AND f.value>0",
        "SELECT count(*) FROM facts f JOIN (hits h JOIN evidence e ON h.fact_id=e.fact_id) ON h.fact_id=f.id AND e.fact_id=f.id",
    ] {
        let hints = three(sql, &hits, &evidence, 5).await;
        let mut expected = vec![want.clone()];
        if sql.contains("f.value>0") {
            expected.push(Predicate {
                field: "value".into(),
                condition: Condition::Compare(Comparison::Greater, Literal::Signed(0)),
            });
        }
        assert_eq!(hints.len(), expected.len(), "{sql}: {hints:?}");
        for predicate in expected {
            assert!(hints.contains(&predicate), "{sql}: {hints:?}");
        }
        assert!(
            three(sql, &hits, &[Some("key-8"), None], 0)
                .await
                .is_empty()
        );
    }
}

#[tokio::test]
async fn nonmandatory_foreign_keys_never_remove_rows() {
    let hits = [Some("key-1"), Some("key-4")];
    let evidence = [Some("key-4")];
    let outer = "SELECT count(*) FROM hits h LEFT JOIN evidence e ON e.fact_id=h.fact_id JOIN facts f ON f.id=h.fact_id";
    assert!(three(outer, &hits, &evidence, 2).await.is_empty());
    let extra = "SELECT count(*) FROM hits h JOIN evidence e ON h.fact_id=e.fact_id JOIN facts f ON h.fact_id=f.id AND (f.id=e.fact_id OR f.value=4)";
    let hints = three(extra, &hits, &evidence, 1).await;
    assert_eq!(
        hints,
        [Predicate {
            field: "id".into(),
            condition: Condition::In(vec![
                Literal::Text("key-1".into()),
                Literal::Text("key-4".into())
            ])
        }]
    );
    let many: Vec<_> = (0..257).map(|n| format!("key-{n}")).collect();
    let many: Vec<_> = many.iter().map(|v| Some(v.as_str())).collect();
    let both = "SELECT count(*) FROM evidence e JOIN hits h ON e.fact_id=h.fact_id JOIN facts f ON f.id=h.fact_id AND f.id=e.fact_id";
    assert_eq!(three(both, &hits, &many, 2).await, hints);
}
