use super::*;

#[test]
fn denied_source_target_edge_and_field_do_not_attempt_evidence_payload_reads() {
    for kind in 0..5 {
        let (fixture, ids) = evidence_fixture_custom(
            kind != 0,
            kind != 1,
            if kind == 2 { "subject" } else { "evidenced_by" },
            kind == 4,
        );
        let mut authorization = grant();
        if kind == 3 {
            authorization.targets = Some(vec![
                ObjectLabelTarget {
                    kind: ObjectKind::Claim,
                    id: ids.0,
                },
                ObjectLabelTarget {
                    kind: ObjectKind::Evidence,
                    id: ids.1,
                },
            ]);
        }
        let mut ctx = context(&fixture, authorization, options()).unwrap();
        let before = crate::engine::authority::evidence_payload_read_attempts();
        let cypher = if kind == 4 {
            "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.locator LIMIT 10"
        } else {
            "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN COUNT(*) LIMIT 1"
        };
        let actual = fixture
            .db
            .query_with_security_context(&mut ctx, &request(cypher, if kind == 4 { 10 } else { 1 }))
            .unwrap();
        let rows = &actual.value(&fixture.db).unwrap().rows;
        if kind == 4 {
            assert!(rows.is_empty());
        } else {
            assert_eq!(rows, &vec![serde_json::json!({"count":0})]);
        }
        assert_eq!(
            crate::engine::authority::evidence_payload_read_attempts(),
            before,
            "denial stage {kind} read Evidence payload"
        );
    }
}

#[test]
fn governed_evidence_payload_uses_original_work_memory_and_only_one_result_row_allowance() {
    let (fixture, ids) = evidence_fixture(true, true, "evidenced_by");
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let memory = ctx.memory.usage().used;
    let pool_before = fixture.db.metrics().unwrap().query_result_memory.used;
    let work = ctx.work.shared().snapshot().unwrap();
    let row_allowance = ctx.remaining_rows;
    let before = crate::engine::authority::evidence_payload_read_attempts();
    let actual = fixture
        .db
        .query_with_security_context(
            &mut ctx,
            &request(
                "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.id, e.locator LIMIT 10",
                10,
            ),
        )
        .unwrap();
    assert_eq!(
        actual.value(&fixture.db).unwrap().rows,
        vec![serde_json::json!({"e.id":ids.1,"e.locator":"line:1"})]
    );
    assert_eq!(
        crate::engine::authority::evidence_payload_read_attempts(),
        before + 1
    );
    assert_eq!(ctx.remaining_rows, row_allowance - 1);
    let after = ctx.work.shared().snapshot().unwrap();
    assert_eq!(after.deadline, work.deadline);
    assert!(after.remaining_io_bytes < work.remaining_io_bytes);
    assert!(after.remaining_candidates < work.remaining_candidates);
    assert_eq!(ctx.memory.usage().used, memory);
    drop(actual);
    assert_eq!(
        fixture.db.metrics().unwrap().query_result_memory.used,
        pool_before
    );
    drop(ctx);
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn revocation_during_evidence_read_discards_projection_without_consuming_result_allowance() {
    let (fixture, _) = evidence_fixture(true, true, "evidenced_by");
    let fixture = Arc::new(fixture);
    let writer = fixture.clone();
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let memory = ctx.memory.usage().used;
    let pool_before = fixture.db.metrics().unwrap().query_result_memory.used;
    let allowance = ctx.remaining_rows;
    let before = crate::engine::authority::evidence_payload_read_attempts();
    let result = crate::engine::authority::with_evidence_read_hook(
        Box::new(move || {
            assert!(
                writer.db.state.try_write().is_ok(),
                "Evidence I/O must not hold a State guard"
            );
            std::thread::scope(|scope| {
                scope.spawn(|| {
                writer.db.publish_object_policy(&manager(), "concurrent-evidence-revocation", &ObjectPolicyPublishRequest {
                    document: serde_json::json!({
                        "format":"cognivium.object-policy.v1", "tenant":"tenant-a", "generation":3,
                        "rules":[
                            {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                            {"id":"deny-reader","effect":"deny","actions":["resource.read"],"selector":{"subjects":["reader"]},"fields":{"all":true,"names":[]}}
                        ]
                    }).to_string(), expected_generation: Some(2), deadline_ms: 30_000,
                }).unwrap();
            }).join().unwrap();
            });
        }),
        || {
            fixture.db.query_with_security_context(
                &mut ctx,
                &request(
                    "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.id LIMIT 10",
                    10,
                ),
            )
        },
    );
    assert!(
        matches!(&result, Err(Error::CodedConflict { code, .. }) if code == "OBJECT_POLICY_GENERATION_CHANGED"),
        "revocation returned {result:?}"
    );
    assert_eq!(
        fixture
            .db
            .current_object_policy(&manager(), 30_000)
            .unwrap()
            .generation(),
        3
    );
    assert_eq!(
        crate::engine::authority::evidence_payload_read_attempts(),
        before + 1
    );
    assert_eq!(ctx.remaining_rows, allowance);
    assert_eq!(ctx.memory.usage().used, memory);
    assert_eq!(
        fixture.db.metrics().unwrap().query_result_memory.used,
        pool_before
    );
    drop(ctx);
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
}
