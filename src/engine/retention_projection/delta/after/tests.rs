use super::*;
use crate::engine::{Database, authority::AuthorityRepository, test_tempdir as tempfile};
use crate::model::{
    ClaimBatchTransitionItem, ClaimBatchTransitionRequest, ClaimStatus, ClaimTransitionRequest,
    ObservationInput, ResourcePayload, ResourceWriteRequest,
};
use cognivium_common::ResourceBudget;
use std::time::Duration;

fn physical() -> crate::engine::test_native_admission::PhysicalPermit {
    crate::engine::test_native_admission::physical_permit()
}
fn request(id: &str) -> ResourceWriteRequest {
    crate::engine::retention_runtime::tests::artifact_request(id, 5000)
}
fn point<'a>(
    memory: &'a SharedMemoryBudget,
    work: &'a mut ResourceBudget,
) -> EvidencePointRead<'a> {
    EvidencePointRead {
        memory,
        work,
        maximum_payload_bytes: 1024 * 1024,
        deadline: None,
    }
}
fn work() -> ResourceBudget {
    ResourceBudget::new(
        4096,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    )
}

fn prove(db: &Database, record: &DurableRecord) -> (AfterProjectionProof, usize) {
    let memory = db.resource_governor.retained_memory();
    let live = db.storage.head().unwrap().0;
    let before = db
        .storage
        .capture_authority(live, record.commit_seq() - 1)
        .unwrap();
    let after = db
        .storage
        .capture_authority(live, record.commit_seq())
        .unwrap();
    let _scratch = memory
        .reserve(projection_scratch_bytes(1024).unwrap())
        .unwrap();
    let mut ledger = work();
    let mut points = point(memory, &mut ledger);
    let (batch, proof) = project_expected_with_after_proof(
        record,
        before.as_ref(),
        1024,
        &mut ProjectionRead::bounded(&mut points),
        memory,
        Deadline::unbounded(),
    )
    .unwrap();
    let used = 4096 - points.work.remaining_candidates();
    let legacy = project_verified_delta_batch(
        record,
        before.as_ref(),
        after.as_ref(),
        1024,
        &mut ProjectionRead::bounded(&mut points),
    )
    .unwrap();
    assert_eq!(batch, legacy);
    proof
        .verify(
            after.as_ref(),
            1024,
            &mut ProjectionRead::bounded(&mut points),
        )
        .unwrap();
    assert!(4096 - points.work.remaining_candidates() >= used);
    (proof, batch.mutations.len())
}

#[test]
fn compact_after_proof_matches_actual_resource_evidence_claim_single_and_batch_authority() {
    let _physical = physical();
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(crate::engine::test_config::bounded_database_fixture(
        root.path(),
    ))
    .unwrap();
    let artifact = db
        .upsert_resource("tenant-a", "proof-artifact", &request("proof-artifact"))
        .unwrap();
    db.upsert_resource(
        "tenant-a",
        "proof-chunk",
        &ResourceWriteRequest {
            id: Some("proof-chunk".into()),
            payload: ResourcePayload::Chunk {
                artifact_id: artifact.id.clone(),
                locator: "line:1".into(),
                text: "body".into(),
                content_digest: None,
            },
            attributes: Default::default(),
            expected_version: None,
        },
    )
    .unwrap();
    let mut claims = Vec::new();
    let current = db
        .storage
        .capture_authority(2, 2)
        .unwrap()
        .resource_version("tenant-a", &artifact.id)
        .unwrap();
    let ResourcePayload::Artifact {
        uri,
        content_digest,
        ..
    } = current.payload
    else {
        unreachable!()
    };
    for i in 0..2 {
        let mut input: ObservationInput = crate::engine::tests::input();
        input.subject = format!("proof-subject-{i}");
        input.evidence.artifact_id = Some(artifact.id.clone());
        input.evidence.artifact_uri = uri.clone();
        input.evidence.content_hash = content_digest.clone();
        // Both references must match the actual registered Artifact. Locations
        // distinguish the two pieces of evidence without forging its identity.
        input.evidence.locator = format!("line:{}", i + 1);
        let response = db
            .ingest("tenant-a", &format!("proof-ingest-{i}"), input)
            .unwrap();
        claims.push((
            response
                .claim_ids
                .first()
                .expect("distinct fixture evidence must produce a claim")
                .clone(),
            response.commit_seq,
        ));
    }
    let first = db
        .transition_claim(
            "tenant-a",
            &claims[0].0,
            "proof-single",
            &ClaimTransitionRequest {
                expected_system_from: claims[0].1,
                new_status: ClaimStatus::Contested,
                superseded_by: None,
                actor: "proof".into(),
                reason: "single transition".into(),
            },
        )
        .unwrap();
    db.transition_claims_batch(
        "tenant-a",
        "proof-batch",
        &ClaimBatchTransitionRequest {
            items: vec![
                ClaimBatchTransitionItem {
                    claim_id: claims[0].0.clone(),
                    expected_system_from: first.commit_seq,
                },
                ClaimBatchTransitionItem {
                    claim_id: claims[1].0.clone(),
                    expected_system_from: claims[1].1,
                },
            ],
            new_status: ClaimStatus::Rejected,
            actor: "proof".into(),
            reason: "batch transition".into(),
        },
    )
    .unwrap();
    let first = crate::engine::contradiction_tests::create_claim(&db, 300, "left");
    let second = crate::engine::contradiction_tests::create_claim(&db, 301, "right");
    let request = crate::engine::contradiction_tests::open_request(&db, first, second);
    db.open_contradiction("tenant-a", "proof-contradiction", &request)
        .unwrap();
    let records = crate::engine::persistence::load_checkpoint_records(
        &db.storage,
        db.storage.head().unwrap().0,
    )
    .unwrap();
    assert_eq!(records.len(), 9);
    for record in &records {
        let (proof, _) = prove(&db, record);
        assert!(!proof.points.is_empty());
    }
    // A real no-op management commit has no points but must still carry its
    // exact sequence and an empty-image proof, independent of its config.
    crate::engine::retention_control::tests::fixture::register(&db, 1);
    let mut all = crate::engine::persistence::load_checkpoint_records(&db.storage, 10).unwrap();
    let noop = all.pop().unwrap();
    let (proof, mutations) = prove(&db, &noop);
    assert!(proof.points.is_empty());
    assert_eq!(mutations, 0);
    // The same point kind/tenant/id traversal validates the already durable
    // source. A historical before view is not acceptable as the after image.
    let record = &records[0];
    let (proof, _) = prove(&db, record);
    let before = db
        .storage
        .capture_authority(db.storage.head().unwrap().0, 0)
        .unwrap();
    let memory = db.resource_governor.retained_memory();
    let mut ledger = work();
    let mut point = point(memory, &mut ledger);
    assert!(
        proof
            .verify(
                before.as_ref(),
                1024,
                &mut ProjectionRead::bounded(&mut point)
            )
            .is_err()
    );
    crate::engine::projection_sync::tests::boundaries::active_fixture(|db, _| {
        let before = db.storage.head().unwrap().0;
        db.reap_retained_artifacts(
            "tenant-a",
            &crate::model::ArtifactRetentionReapRequest {
                cutoff: 6000,
                after: None,
                max_artifacts: 1,
                max_dependencies_per_artifact: 128,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
        let head = db.storage.head().unwrap().0;
        assert!(head > before);
        let records =
            crate::engine::persistence::load_checkpoint_records(&db.storage, head).unwrap();
        let affected: Vec<_> = records.iter().filter(|record| matches!(record, DurableRecord::Integration(r) if matches!(r.operation, IntegrationOperation::ApplyArtifactRetention { .. }))).collect();
        assert_eq!(affected.len(), 1);
        let (proof, _) = prove(&db, affected[0]);
        assert!(!proof.points.is_empty());
    });
}

#[test]
fn compact_after_proof_charges_utf8_points_and_ignores_unrelated_envelope_bytes() {
    let _physical = physical();
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(crate::engine::test_config::bounded_database_fixture(
        root.path(),
    ))
    .unwrap();
    let maximum = cognivium_resource_api::MAX_IDENTIFIER_BYTES;
    let id = format!("{}a", "中文键".repeat((maximum - 1) / "中文键".len()));
    assert_eq!(id.len(), maximum);
    let mut input = request(&id);
    let ResourcePayload::Artifact {
        uri,
        content_digest,
        ..
    } = &mut input.payload
    else {
        unreachable!()
    };
    *uri = "urn:proof-maximum-identifier".into();
    *content_digest = "sha256:proof00000000".into();
    db.upsert_resource("tenant-a", "proof-utf8", &input)
        .unwrap();
    let mut records = crate::engine::persistence::load_checkpoint_records(&db.storage, 1).unwrap();
    let record = records.pop().unwrap();
    let (proof, _) = prove(&db, &record);
    let bytes = proof.retained_bytes();
    assert!(bytes >= id.len() && bytes < maximum + 4096);
    let mut expanded = record.clone();
    let DurableRecord::Integration(integration) = &mut expanded else {
        unreachable!()
    };
    integration.audit.subject = "unrelated-audit-envelope".repeat(65536);
    let (large, _) = prove(&db, &expanded);
    assert_eq!(large.retained_bytes(), bytes);
    assert_eq!(large.digest, proof.digest);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let before = db.storage.capture_authority(1, 0).unwrap();
    let mut ledger = work();
    let mut point = point(&memory, &mut ledger);
    let held = memory.reserve(memory.available_bytes()).unwrap();
    assert!(
        project_expected_with_after_proof(
            &record,
            before.as_ref(),
            1024,
            &mut ProjectionRead::bounded(&mut point),
            &memory,
            Deadline::unbounded()
        )
        .is_err()
    );
    drop(held);
    assert_eq!(memory.usage().used, 0);
    let mut ledger = work();
    let mut point = self::point(&memory, &mut ledger);
    assert!(
        project_expected_with_after_proof(
            &record,
            before.as_ref(),
            1024,
            &mut ProjectionRead::bounded(&mut point),
            &memory,
            Deadline::after(Duration::ZERO)
        )
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);

    // Zero-point records admit exactly their actual retained proof fee, with
    // no fake one-record hash workspace or independent pool.
    crate::engine::retention_control::tests::fixture::register(&db, 1);
    let mut all = crate::engine::persistence::load_checkpoint_records(&db.storage, 2).unwrap();
    let noop = all.pop().unwrap();
    let before = db.storage.capture_authority(2, 1).unwrap();
    let make = |sponsor: &SharedMemoryBudget| {
        let mut ledger = work();
        let mut reader = self::point(sponsor, &mut ledger);
        project_expected_with_after_proof(
            &noop,
            before.as_ref(),
            1024,
            &mut ProjectionRead::bounded(&mut reader),
            sponsor,
            Deadline::unbounded(),
        )
    };
    let measurement = SharedMemoryBudget::new(4096);
    let (_, proof) = make(&measurement).unwrap();
    let fee = proof.retained_bytes();
    assert_eq!(measurement.usage().used, fee);
    drop(proof);
    assert_eq!(measurement.usage().used, 0);
    let exact = SharedMemoryBudget::new(fee);
    drop(make(&exact).unwrap());
    assert_eq!(exact.usage().used, 0);
    let short = SharedMemoryBudget::new(fee - 1);
    assert!(make(&short).is_err());
    assert_eq!(short.usage().used, 0);
    let ancestor = SharedMemoryBudget::new(fee * 2);
    let child = ancestor.child(fee);
    let pressure = ancestor.reserve(fee + 1).unwrap();
    assert!(make(&child).is_err());
    assert_eq!(child.usage().used, 0);
    drop(pressure);
    drop(make(&child).unwrap());
    assert_eq!(ancestor.usage().used, 0);
}
