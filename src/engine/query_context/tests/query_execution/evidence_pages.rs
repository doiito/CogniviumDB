use super::*;

fn begin() -> QueryPageRequest {
    serde_json::from_value(serde_json::json!({
        "query": request("MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.id LIMIT 10", 10),
        "page_rows":1,"execution":"streaming"
    }))
    .unwrap()
}

#[test]
fn streaming_denied_derived_edge_does_not_read_evidence_body() {
    let (fixture, _) = evidence_fixture(true, true, "subject");
    let ctx = context(&fixture, grant(), options()).unwrap();
    let before = crate::engine::authority::evidence_payload_read_attempts();
    let result = fixture
        .db
        .query_page_with_security_context(ctx, &begin())
        .unwrap();
    let page = result.value(&fixture.db).unwrap();
    eprintln!(
        "evidence_page_case=edge_denied rows={} payload_attempts={}",
        page.rows.len(),
        crate::engine::authority::evidence_payload_read_attempts() - before
    );
    assert!(page.rows.is_empty());
    assert_eq!(
        crate::engine::authority::evidence_payload_read_attempts(),
        before,
        "denied streaming Evidence edge must not read its body"
    );
}

#[test]
fn streaming_evidence_payload_one_short_refuses_without_publishing_a_row() {
    let locator = format!("line:{}", "位".repeat(16_384));
    let (fixture, pairs) = evidence_fixture_sized(true, true, "evidenced_by", false, &locator, 1);
    let payload_bytes = payload_bytes(&fixture, &pairs[0].1);
    let mut limits = options();
    limits.maximum_payload_bytes = payload_bytes - 1;
    let ctx = context(&fixture, grant(), limits).unwrap();
    let result = fixture.db.query_page_with_security_context(ctx, &begin());
    eprintln!(
        "evidence_page_case=payload_one_short payload_bytes={payload_bytes} cap={} published={}",
        payload_bytes - 1,
        result.is_ok()
    );
    assert!(
        matches!(&result, Err(Error::Backpressure { code, .. }) if code=="AUTHORITY_EVIDENCE_PAYLOAD_LIMIT"),
        "streaming Evidence must enforce its original point payload limit"
    );
}

fn continue_page(token: &str) -> QueryPageRequest {
    serde_json::from_value(serde_json::json!({"continuation":token})).unwrap()
}

fn payload_bytes(fixture: &Fixture, evidence_id: &str) -> usize {
    let head = fixture.db.state.read().unwrap().commit_seq;
    let reader = crate::engine::authority::AuthorityRepository::capture_authority(
        &fixture.db.storage,
        head,
        head,
    )
    .unwrap();
    let value = reader.evidence("tenant-a", evidence_id).unwrap();
    crate::engine::authority::test_evidence_payload_bytes(&value).unwrap()
}

#[test]
fn streaming_evidence_exact_payload_keeps_result_owned_and_refunds_after_drop() {
    let locator = format!("line:{}", "位".repeat(16_384));
    let (fixture, pairs) = evidence_fixture_sized(true, true, "evidenced_by", false, &locator, 1);
    let n = payload_bytes(&fixture, &pairs[0].1);
    let mut limits = options();
    limits.maximum_payload_bytes = n;
    let mut start = begin();
    start.query.as_mut().unwrap().cypher =
        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.locator LIMIT 1".into();
    let before = crate::engine::authority::evidence_payload_read_attempts();
    let page = fixture
        .db
        .query_page_with_security_context(context(&fixture, grant(), limits).unwrap(), &start)
        .unwrap();
    let value = page.value(&fixture.db).unwrap();
    assert_eq!(value.rows, vec![serde_json::json!({"e.locator":locator})]);
    assert!(value.complete);
    assert!(value.continuation.is_none());
    assert_eq!(
        crate::engine::authority::evidence_payload_read_attempts(),
        before + 1
    );
    assert!(fixture.db.metrics().unwrap().query_result_memory.used > 0);
    drop(page);
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);
}

#[test]
fn streaming_source_target_exact_grant_and_field_denials_do_not_read_body() {
    for kind in 0..4 {
        let (fixture, pair) =
            evidence_fixture_custom(kind != 0, kind != 1, "evidenced_by", kind == 3);
        let mut authorization = grant();
        if kind == 2 {
            authorization.targets = Some(vec![
                ObjectLabelTarget {
                    kind: ObjectKind::Claim,
                    id: pair.0,
                },
                ObjectLabelTarget {
                    kind: ObjectKind::Evidence,
                    id: pair.1,
                },
            ]);
        }
        let mut start = begin();
        if kind == 3 {
            start.query.as_mut().unwrap().cypher =
                "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.locator LIMIT 10".into();
        }
        let before = crate::engine::authority::evidence_payload_read_attempts();
        let page = fixture
            .db
            .query_page_with_security_context(
                context(&fixture, authorization, options()).unwrap(),
                &start,
            )
            .unwrap();
        assert!(page.value(&fixture.db).unwrap().rows.is_empty());
        assert_eq!(
            crate::engine::authority::evidence_payload_read_attempts(),
            before,
            "denial stage {kind}"
        );
        drop(page);
        assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
        assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);
    }
}

#[test]
fn streaming_evidence_continuation_cannot_refill_the_original_io_account() {
    let locator = format!("line:{}", "位".repeat(16_384));
    let (fixture, pairs) = evidence_fixture_sized(true, true, "evidenced_by", false, &locator, 2);
    let ctx = context(&fixture, grant(), options()).unwrap();
    let work = ctx.work.shared().clone();
    let first = fixture
        .db
        .query_page_with_security_context(ctx, &begin())
        .unwrap();
    let token = first
        .value(&fixture.db)
        .unwrap()
        .continuation
        .clone()
        .unwrap();
    let n = payload_bytes(&fixture, &pairs[0].1);
    work.with_budget(|budget| {
        let remaining = budget.remaining_io_bytes();
        assert!(remaining > n as u64);
        budget.consume_io(remaining - (n as u64 - 1))
    })
    .unwrap();
    let before = crate::engine::authority::evidence_payload_read_attempts();
    let result = fixture.db.query_page_with_security_context(
        context(&fixture, grant(), options()).unwrap(),
        &continue_page(&token),
    );
    assert!(
        matches!(&result,Err(Error::Backpressure{code,..}) if code=="BUDGET_EXCEEDED"),
        "original I/O account outcome {result:?}"
    );
    assert_eq!(
        crate::engine::authority::evidence_payload_read_attempts(),
        before + 1
    );
    assert!(work.snapshot().unwrap().remaining_io_bytes < n as u64);
    fixture.db.cancel_query_page_session(&token);
    drop(first);
    drop(work);
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);
}

#[test]
fn streaming_evidence_continuation_keeps_session_snapshot_and_replay_does_not_refund_work() {
    let (fixture, mut pairs) =
        evidence_fixture_sized(true, true, "evidenced_by", false, "line:1", 2);
    pairs.sort();
    let ctx = context(&fixture, grant(), options()).unwrap();
    let work = ctx.work.shared().clone();
    let first = fixture
        .db
        .query_page_with_security_context(ctx, &begin())
        .unwrap();
    let original = first.value(&fixture.db).unwrap();
    let snapshot = original.snapshot_seq;
    assert_eq!(original.rows, vec![serde_json::json!({"e.id":pairs[0].1})]);
    let token = original.continuation.clone().unwrap();
    let from = fixture.db.state.read().unwrap().knowledge.claims[&pairs[1].0].system_from;
    fixture
        .db
        .transition_claim(
            "tenant-a",
            &pairs[1].0,
            "after-first-evidence-page",
            &ClaimTransitionRequest {
                expected_system_from: from,
                new_status: ClaimStatus::Rejected,
                superseded_by: None,
                actor: "reviewer".into(),
                reason: "concurrent transition".into(),
            },
        )
        .unwrap();
    let second = fixture
        .db
        .query_page_with_security_context(
            context(&fixture, grant(), options()).unwrap(),
            &continue_page(&token),
        )
        .unwrap();
    let value = second.value(&fixture.db).unwrap();
    assert_eq!(value.snapshot_seq, snapshot);
    assert_eq!(value.rows, vec![serde_json::json!({"e.id":pairs[1].1})]);
    let after_second = work.snapshot().unwrap();
    let replay = fixture
        .db
        .query_page_with_security_context(
            context(&fixture, grant(), options()).unwrap(),
            &continue_page(&token),
        )
        .unwrap();
    let repeated = replay.value(&fixture.db).unwrap();
    assert_eq!(repeated.rows, value.rows);
    assert_eq!(repeated.continuation, value.continuation);
    assert_eq!(repeated.receipt.ordinal, value.receipt.ordinal);
    let after_replay = work.snapshot().unwrap();
    assert_eq!(after_replay.deadline, after_second.deadline);
    assert!(after_replay.remaining_candidates < after_second.remaining_candidates);
    assert!(after_replay.remaining_io_bytes < after_second.remaining_io_bytes);
    fixture.db.cancel_query_page_session(&token);
    drop(replay);
    drop(second);
    drop(first);
    drop(work);
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);
}

#[test]
fn streaming_evidence_skip_limit_preserves_global_logical_order() {
    let (fixture, mut pairs) =
        evidence_fixture_sized(true, true, "evidenced_by", false, "line:1", 2);
    pairs.sort();
    let mut start = begin();
    start.query.as_mut().unwrap().cypher =
        "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) RETURN e.id SKIP 1 LIMIT 1".into();
    let result = fixture
        .db
        .query_page_with_security_context(context(&fixture, grant(), options()).unwrap(), &start)
        .unwrap();
    let page = result.value(&fixture.db).unwrap();
    assert_eq!(page.rows, vec![serde_json::json!({"e.id":pairs[1].1})]);
    assert!(page.complete);
    assert!(page.continuation.is_none());
    assert_eq!(page.receipt.next_row_offset, 1);
    drop(result);
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
}

#[test]
fn streaming_evidence_body_cannot_publish_after_its_original_page_deadline() {
    let (fixture, _) = evidence_fixture(true, true, "evidenced_by");
    let ctx = context(&fixture, grant(), options()).unwrap();
    let result = crate::engine::authority::with_evidence_read_hook(
        Box::new(|| {
            std::thread::sleep(Duration::from_millis(1100));
        }),
        || fixture.db.query_page_with_security_context(ctx, &begin()),
    );
    assert!(matches!(result, Err(Error::DeadlineExceeded)));
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);
}

#[test]
fn streaming_evidence_pinned_adapter_rejects_a_different_context_snapshot_before_read() {
    let (fixture, pair) = evidence_fixture(true, true, "evidenced_by");
    let mut ctx = context(&fixture, grant(), options()).unwrap();
    let snapshot = ctx.snapshot;
    let reader = crate::engine::authority::AuthorityRepository::capture_authority(
        &fixture.db.storage,
        snapshot,
        snapshot,
    )
    .unwrap();
    let input = [pair.1];
    let before = crate::engine::authority::evidence_payload_read_attempts();
    let read = crate::engine::query_context::GovernedEvidenceRead {
        snapshot: Some((snapshot + 1, reader.as_ref())),
        tenant: "tenant-a",
        ids: &input,
        deadline: Deadline::after(Duration::from_secs(1)),
    };
    let result = ctx.visit_governed_evidence_from(&fixture.db, read, &mut |_, _| {
        panic!("wrong snapshot reached decoder")
    });
    assert!(matches!(result, Err(Error::Forbidden)));
    assert_eq!(
        crate::engine::authority::evidence_payload_read_attempts(),
        before
    );
}
