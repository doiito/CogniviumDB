use super::tests::shared_resource;
use super::tests::{counts, deadline, request, resources};
use super::*;
use serde_json::json;

#[test]
fn native_batch_reused_legacy_alias_recovers_from_wal_failure_and_backup() {
    use cognivium_wal::{FaultAction, FaultPoint};
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let backup_root = tempfile::tempdir().unwrap();
    let backup = backup_root.path().join("backup");
    let db = Database::open(config.clone()).unwrap();
    let legacy = shared_resource("shared-candidate").pop().unwrap();
    let original = db
        .upsert_resource("tenant", &legacy.idempotency_key, &legacy.request)
        .unwrap();
    db.wal_faults()
        .unwrap()
        .arm(FaultPoint::BeforeDataSync, 1, FaultAction::Error)
        .unwrap();
    assert!(
        db.ingest_observations_batch(
            "tenant",
            "recover-alias",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            |_| Ok(shared_resource("shared-candidate"))
        )
        .is_err()
    );
    assert!(!db.is_ready());
    assert_eq!(counts(&db), (1, 0, 0, 1));
    drop(db);
    let db = Database::open(config).unwrap();
    assert_eq!(counts(&db), (2, 5, 5, 1));
    let replay = db
        .ingest_observations_batch(
            "tenant",
            "recover-alias",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            |_| Ok(shared_resource("shared-candidate")),
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.resources[0].trace_id, original.trace_id);
    db.checkpoint().unwrap();
    db.backup(&backup).unwrap();
    drop(db);
    let db = Database::open(DatabaseConfig::new(backup)).unwrap();
    assert_eq!(counts(&db), (2, 5, 5, 1));
    let legacy_replay = db
        .upsert_resource("tenant", &legacy.idempotency_key, &legacy.request)
        .unwrap();
    assert!(legacy_replay.idempotent_replay);
    assert_eq!(legacy_replay.trace_id, original.trace_id);
    assert_eq!(legacy_replay.commit_seq, original.commit_seq);
    assert_eq!(legacy_replay.version, original.version);
    assert!(
        db.observation_batch_receipt("tenant", "recover-alias", deadline())
            .unwrap()
            .receipt
            .is_some()
    );
}

#[test]
fn native_batch_wal_faults_reopen_as_zero_or_complete_with_original_receipt() {
    use cognivium_wal::{FaultAction, FaultPoint};
    for point in [
        FaultPoint::HeaderPartial,
        FaultPoint::PayloadWritten,
        FaultPoint::BeforeDataSync,
        FaultPoint::Installed,
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(root.path());
        let db = Database::open(config.clone()).unwrap();
        let faults = db.wal_faults().unwrap();
        faults.arm(point, 1, FaultAction::Error).unwrap();
        assert!(
            db.ingest_observations_batch(
                "tenant",
                "fault",
                request(ObservationBatchDisposition::Committed),
                deadline(),
                resources
            )
            .is_err()
        );
        assert!(faults.was_triggered());
        assert!(!db.is_ready());
        assert_eq!(counts(&db), (0, 0, 0, 0));
        assert!(matches!(
            db.observation_batch_receipt("tenant", "fault", deadline()),
            Err(Error::RecoveryRequired { .. })
        ));
        drop(db);
        let db = Database::open(config).unwrap();
        let complete = matches!(point, FaultPoint::BeforeDataSync | FaultPoint::Installed);
        let receipt = db
            .observation_batch_receipt("tenant", "fault", deadline())
            .unwrap();
        assert_eq!(receipt.receipt.is_some(), complete, "{point:?}");
        drop(receipt);
        assert_eq!(
            counts(&db),
            if complete { (1, 5, 5, 1) } else { (0, 0, 0, 0) }
        );
        let replay = db
            .ingest_observations_batch(
                "tenant",
                "fault",
                request(ObservationBatchDisposition::Committed),
                deadline(),
                resources,
            )
            .unwrap();
        assert_eq!(replay.idempotent_replay, complete);
        assert_eq!(replay.commit_seq, 1);
        assert_eq!(counts(&db), (1, 5, 5, 1));
        assert!(db.is_ready());
    }
}

#[test]
fn native_batch_publication_faults_preserve_the_whole_wal_commit_after_reopen() {
    use cognivium_storage_local::{FaultAction, FaultPoint};
    for point in [
        FaultPoint::BeforeReplace,
        FaultPoint::ManifestReplaced,
        FaultPoint::BeforeInstall,
        FaultPoint::Installed,
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(root.path());
        config.storage.freeze_rows = 1;
        let db = Database::open(config.clone()).unwrap();
        let faults = db.publication_faults();
        faults.arm(point, 1, FaultAction::Error).unwrap();
        let _uncertain = db.ingest_observations_batch(
            "tenant",
            "publication",
            request(ObservationBatchDisposition::Committed),
            deadline(),
            resources,
        );
        assert!(faults.was_triggered());
        assert!(!db.is_ready());
        assert!(
            db.ingest_observations_batch(
                "tenant",
                "other",
                request(ObservationBatchDisposition::Committed),
                deadline(),
                resources
            )
            .is_err()
        );
        drop(db);
        let db = Database::open(config).unwrap();
        assert!(db.is_ready());
        let original = db
            .observation_batch_receipt("tenant", "publication", deadline())
            .unwrap();
        assert_eq!(original.receipt.as_ref().unwrap().items.len(), 5);
        drop(original);
        let replay = db
            .ingest_observations_batch(
                "tenant",
                "publication",
                request(ObservationBatchDisposition::Committed),
                deadline(),
                resources,
            )
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(counts(&db), (1, 5, 5, 1));
    }
}

#[test]
fn native_batch_checkpoint_backup_restore_preserves_original_pending_receipt() {
    let root = tempfile::tempdir().unwrap();
    let parent = tempfile::tempdir().unwrap();
    let backup = parent.path().join("backup");
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let req = request(ObservationBatchDisposition::ReviewRequired);
    let original = db
        .ingest_observations_batch("tenant", "backup", req.clone(), deadline(), resources)
        .unwrap();
    assert_eq!(db.checkpoint().unwrap().commit_seq, 1);
    db.promote(
        "tenant",
        &original.items[0].external_observation_id,
        "review",
        &PromotionRequest {
            expected_commit_seq: 1,
            reviewer: "human".into(),
            reason: "checked".into(),
        },
    )
    .unwrap();
    assert_eq!(db.backup(&backup).unwrap().commit_seq, 2);
    drop(db);
    let db = Database::open(DatabaseConfig::new(backup)).unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, 2);
    assert_eq!(counts(&db), (2, 5, 1, 1));
    let restored = db
        .observation_batch_receipt("tenant", "backup", deadline())
        .unwrap();
    assert_eq!(
        restored.receipt.as_ref().unwrap().transaction_digest,
        original.transaction_digest
    );
    drop(restored);
    let replay = db
        .ingest_observations_batch("tenant", "backup", req, deadline(), resources)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.items[0].status, ObservationStatus::ReviewRequired);
    assert_eq!(replay.commit_seq, 1);
    assert_eq!(counts(&db), (2, 5, 1, 1));
}

#[test]
fn native_batch_graph_and_scalar_consumers_exclude_private_receipts() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let mut req = request(ObservationBatchDisposition::Committed);
    req.items[0].input.object = TypedValue::Resource("urn:b".into());
    req.items[0].input.text = "unique-batch-seed".into();
    req.items[1].input.object = TypedValue::Resource("urn:c".into());
    req.items[1].input.text = "unrelated edge".into();
    let response = db
        .ingest_observations_batch("tenant", "indexes", req, deadline(), resources)
        .unwrap();
    let claims = db.current_claims("tenant", 1, None, 100).unwrap();
    assert_eq!(claims.len(), 5);
    assert!(claims.iter().any(|c| c.object == TypedValue::Integer(0)));
    assert!(
        claims
            .iter()
            .any(|c| c.object == TypedValue::Boolean(false))
    );
    let found = db
        .search_resources(
            "tenant",
            &ResourceSearchRequest {
                filter: ResourceFilter::Exact {
                    field: "scope".into(),
                    value: "project".into(),
                },
                snapshot_seq: None,
                limit: 100,
            },
        )
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, "candidate-indexes");
    let graph = db
        .retrieve(
            "tenant",
            &RetrievalRequest {
                max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                max_scan_work: RetrievalRequest::DEFAULT_MAX_SCAN_WORK,
                max_materialized_bytes: RetrievalRequest::DEFAULT_MAX_MATERIALIZED_BYTES,
                deadline_ms: RetrievalRequest::DEFAULT_DEADLINE_MS,
                query: "unique-batch-seed".into(),
                query_vector: vec![],
                max_hops: 2,
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
            },
        )
        .unwrap();
    let ids = graph
        .facts
        .iter()
        .map(|f| f.claim.id.as_str())
        .collect::<BTreeSet<_>>();
    assert!(ids.contains(response.items[0].claim_ids[0].as_str()));
    assert!(ids.contains(response.items[1].claim_ids[0].as_str()));
    assert_eq!(
        graph.trace.graph_access_operator.as_deref(),
        Some("CsrCscGraphExpand")
    );
    assert!(
        db.current_claims("other-tenant", 1, None, 100)
            .unwrap()
            .is_empty()
    );
    assert!(
        db.observation_batch_receipt("other-tenant", "indexes", deadline())
            .unwrap()
            .receipt
            .is_none()
    );
}

#[test]
fn native_batch_concurrent_authority_readers_observe_zero_or_all_five_claims() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(root.path())).unwrap());
    assert!(
        db.current_claims("tenant", 1, None, 100)
            .unwrap()
            .is_empty()
    );
    let finished = Arc::new(AtomicBool::new(false));
    let started = Arc::new(std::sync::Barrier::new(2));
    let reader = {
        let db = db.clone();
        let done = finished.clone();
        let barrier = started.clone();
        std::thread::spawn(move || {
            barrier.wait();
            let end = Instant::now() + Duration::from_secs(10);
            while !done.load(Ordering::Acquire) && Instant::now() < end {
                let rows = db.current_claims("tenant", 1, None, 100).unwrap();
                assert!(matches!(rows.len(), 0 | 5));
                std::thread::yield_now();
            }
            assert!(done.load(Ordering::Acquire));
            assert_eq!(db.current_claims("tenant", 1, None, 100).unwrap().len(), 5);
        })
    };
    started.wait();
    let result = db.ingest_observations_batch(
        "tenant",
        "reader",
        request(ObservationBatchDisposition::Committed),
        deadline(),
        resources,
    );
    finished.store(true, Ordering::Release);
    result.unwrap();
    reader.join().unwrap();
}

#[test]
fn native_batch_projection_capacity_rejection_consumes_no_sequence_or_receipt() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let req = request(ObservationBatchDisposition::Committed);
    let error = db
        .ingest_observations_batch("tenant", "capacity", req.clone(), deadline(), |preview| {
            let mut values = resources(preview)?;
            values[0].request.attributes.insert(
                "oversized".into(),
                json!("x".repeat(cognivium_wal::MAX_FRAME_PAYLOAD_BYTES)),
            );
            Ok(values)
        })
        .unwrap_err();
    assert!(
        matches!(error, Error::InvalidInput(ref message) if message.contains("encoded byte limit")),
        "{error:?}"
    );
    assert_eq!(counts(&db), (0, 0, 0, 0));
    assert!(
        db.observation_batch_receipt("tenant", "capacity", deadline())
            .unwrap()
            .receipt
            .is_none()
    );
    assert!(
        !db.ingest_observations_batch("tenant", "capacity", req, deadline(), resources)
            .unwrap()
            .idempotent_replay
    );
}

#[test]
fn native_batch_retention_delta_covers_all_children_and_keeps_the_original_bound() {
    use crate::engine::authority::AuthorityRepository;
    use cognivium_retention_api::RetentionRecord;
    use cognivium_retention_api::delta::RetentionDeltaMutation;
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    db.upsert_resource(
        "tenant",
        "artifact",
        &ResourceWriteRequest {
            id: Some("artifact-1".into()),
            payload: ResourcePayload::Artifact {
                uri: "s3://documents/source".into(),
                content_digest: "sha256:source-hash".into(),
                mime_type: "text/plain".into(),
                license: None,
                retention_class: Some("standard".into()),
                retention_until: Some(5000),
                legal_hold: false,
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let mut req = request(ObservationBatchDisposition::Committed);
    for item in &mut req.items {
        item.input.evidence.artifact_id = Some("artifact-1".into());
        item.input.evidence.content_hash = "sha256:source-hash".into();
    }
    db.ingest_observations_batch("tenant", "retention", req, deadline(), resources)
        .unwrap();
    let records = load_checkpoint_records(&db.storage, 2).unwrap();
    assert_eq!(records.len(), 2);
    let before = AuthorityRepository::capture_authority(&db.storage, 2, 1).unwrap();
    let after = AuthorityRepository::capture_authority(&db.storage, 2, 2).unwrap();
    let mut work = ResourceBudget::new(100, 1024 * 1024, deadline());
    let mut point = crate::engine::authority::EvidencePointRead {
        memory: db.resource_governor.retained_memory(),
        maximum_payload_bytes: db.resource_governor.retained_memory().available_bytes(),
        deadline: Some(work.deadline()),
        work: &mut work,
    };
    let delta = crate::engine::retention_projection::delta::project_delta_batch(
        &records[1],
        before.as_ref(),
        after.as_ref(),
        100,
        &mut point,
    )
    .unwrap();
    assert_eq!(delta.expected_previous, CommitSeq(1));
    assert_eq!(delta.commit_seq, CommitSeq(2));
    let claims = delta
        .mutations
        .iter()
        .filter(|m| {
            matches!(
                m,
                RetentionDeltaMutation::Put(RetentionRecord::Claim { .. })
            )
        })
        .count();
    let evidence = delta
        .mutations
        .iter()
        .filter(|m| {
            matches!(
                m,
                RetentionDeltaMutation::Put(RetentionRecord::Evidence { .. })
            )
        })
        .count();
    assert_eq!(claims, 5);
    assert_eq!(evidence, 5);
    assert!(
        crate::engine::retention_projection::delta::project_delta_batch(
            &records[1],
            before.as_ref(),
            after.as_ref(),
            delta.mutations.len() - 1,
            &mut point
        )
        .is_err()
    );
}
