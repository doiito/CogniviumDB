//! Real secured Resource projections and Index lifecycle beside Some Active.
use super::*;
use crate::model::{
    DeleteRequest, IndexActivationRequest, IndexReclaimRequest, IndexRollbackRequest,
};

#[test]
fn actual_secured_artifact_projection_and_index_lifecycle_keep_active_delta_through_replay_and_reopen()
 {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(true, 0);
    let (db, config, resources) = public(&f);
    assert_eq!(db.active_resource_policy_for_test().commit_seq, 4);
    let (authority, writer) = db.active_resource_writer_for_test();
    let request = artifact_request("actual-active-artifact", 5000);
    let first = writer
        .upsert(&db, "active-artifact-create", &request)
        .unwrap();
    assert_eq!((first.version, first.commit_seq), (1, 5));
    assert_eq!(
        db.active_retention_due_for_test("tenant-a", 6000).unwrap(),
        vec!["actual-active-artifact"]
    );
    assert!(
        writer
            .upsert(&db, "active-artifact-create", &request)
            .unwrap()
            .idempotent_replay
    );
    let mut input = crate::engine::tests::input();
    let crate::model::ResourcePayload::Artifact {
        uri,
        content_digest,
        ..
    } = &request.payload
    else {
        unreachable!()
    };
    input.evidence.artifact_id = Some(first.id.clone());
    input.evidence.artifact_uri = uri.clone();
    input.evidence.content_hash = content_digest.clone();
    input.text = "actual active index needle".into();
    let claim = db
        .ingest("tenant-a", "active-linked-evidence", input)
        .unwrap();
    assert_eq!(claim.claim_ids.len(), 1);
    let mut updated = request.clone();
    updated.expected_version = Some(1);
    let crate::model::ResourcePayload::Artifact {
        retention_until, ..
    } = &mut updated.payload
    else {
        unreachable!()
    };
    *retention_until = Some(7000);
    writer
        .upsert(&db, "active-artifact-update", &updated)
        .unwrap();
    assert!(
        db.active_retention_due_for_test("tenant-a", 6000)
            .unwrap()
            .is_empty()
    );
    let index = super::super::super::index_build_support::paged_request();
    assert!(
        db.active_index_generation("system", "claim-fulltext")
            .unwrap()
            .is_none()
    );
    // The original Catalog already owns generation1. Native paged builds
    // allocate2/3, exactly as the existing encrypted Index lifecycle matrix.
    for generation in [2, 3] {
        let head = db.commit_seq().unwrap();
        let key = format!("active-index-build-{generation}");
        assert_eq!(
            db.build_index_generation("system", &key, &index)
                .unwrap()
                .commit_seq,
            head + 1
        );
        assert!(
            db.build_index_generation("system", &key, &index)
                .unwrap()
                .idempotent_replay
        );
        assert_eq!(
            db.activate_index_generation(
                "system",
                "claim-fulltext",
                &format!("active-index-activate-{generation}"),
                &IndexActivationRequest {
                    generation,
                    expected_active_generation: (generation == 3).then_some(2)
                }
            )
            .unwrap()
            .commit_seq,
            head + 2
        );
        let bundle = db
            .retrieve(
                "tenant-a",
                &crate::model::RetrievalRequest {
                    query: "active index needle".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(bundle.snapshot_seq, head + 2);
        assert!(!bundle.facts.is_empty() && !bundle.evidence.is_empty());
    }
    db.rollback_index_generation(
        "system",
        "claim-fulltext",
        "active-index-rollback",
        &IndexRollbackRequest {
            target_generation: 2,
            expected_active_generation: 3,
        },
    )
    .unwrap();
    let reclaimed = db
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "active-index-reclaim",
            &IndexReclaimRequest {
                retain_retired_generations: 0,
                minimum_retired_commits: 0,
                max_reclaims: 16,
                quarantine_grace_seconds: 3_600,
            },
        )
        .unwrap();
    assert_eq!(reclaimed.reclaimed_generations, vec![3]);
    let delete = DeleteRequest {
        expected_version: 2,
        reason: "actual retirement".into(),
    };
    assert_eq!(
        writer
            .delete(
                &db,
                "actual-active-artifact",
                "active-artifact-delete",
                &delete
            )
            .unwrap()
            .version,
        3
    );
    assert!(
        db.active_retention_due_for_test("tenant-a", 8000)
            .unwrap()
            .is_empty()
    );
    let head = db.commit_seq().unwrap();
    db.ready().unwrap();
    assert_eq!(db.metrics().unwrap().transaction_memory.used, 0);
    drop((writer, authority, db));
    let reopened = EncryptedDatabase::open(config, resources).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), head);
    assert!(
        reopened
            .active_retention_due_for_test("tenant-a", 8000)
            .unwrap()
            .is_empty()
    );
    let (_authority, writer) = reopened.active_resource_writer_for_test();
    assert!(
        writer
            .delete(
                &reopened,
                "actual-active-artifact",
                "active-artifact-delete",
                &delete
            )
            .unwrap()
            .idempotent_replay
    );
}
