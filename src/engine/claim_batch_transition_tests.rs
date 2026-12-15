use super::*;

fn claim_input(ordinal: usize) -> ObservationInput {
    ObservationInput {
        subject: format!("entity:{ordinal}"),
        predicate: "state".into(),
        object: TypedValue::String("online".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.99,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: format!("urn:batch:{ordinal}"),
            content_hash: format!("sha256:batch-{ordinal}"),
            locator: "line:1".into(),
            trust: 0.99,
        },
        text: format!("batch claim {ordinal}"),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

fn create_claims(db: &Database, count: usize) -> Vec<ClaimBatchTransitionItem> {
    (0..count)
        .map(|ordinal| {
            let response = db
                .ingest(
                    "tenant-a",
                    &format!("create-{ordinal}"),
                    claim_input(ordinal),
                )
                .unwrap();
            ClaimBatchTransitionItem {
                claim_id: response.claim_ids[0].clone(),
                expected_system_from: response.commit_seq,
            }
        })
        .collect()
}

fn request(items: Vec<ClaimBatchTransitionItem>) -> ClaimBatchTransitionRequest {
    ClaimBatchTransitionRequest {
        items,
        new_status: ClaimStatus::Rejected,
        actor: "batch-reviewer".into(),
        reason: "source retraction".into(),
    }
}

fn wal_bytes(directory: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fs::read_dir(directory.join("wal"))
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            (path.clone(), fs::read(path).unwrap())
        })
        .collect()
}

#[test]
fn batch_transition_is_one_commit_and_survives_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    let mut items = create_claims(&db, 2);
    items.reverse();

    let response = db
        .transition_claims_batch("tenant-a", "reject-two", &request(items.clone()))
        .unwrap();
    assert_eq!(response.commit_seq, 3);
    assert!(response.resource_id.starts_with("claim-batch:"));
    let replay = db
        .transition_claims_batch("tenant-a", "reject-two", &request(items))
        .unwrap();
    assert_eq!(replay.resource_id, response.resource_id);
    assert!(replay.idempotent_replay);
    let legacy = db.test_management_record(response.commit_seq).unwrap();
    assert_eq!(legacy.format_version, 1);
    assert!(legacy.outbox.hook.is_none());

    let state = db.state.read().unwrap();
    let mut transitioned = state
        .knowledge
        .claims
        .values()
        .filter(|claim| claim.tenant_id == "tenant-a")
        .collect::<Vec<_>>();
    transitioned.sort_by(|left, right| left.id.cmp(&right.id));
    assert_eq!(transitioned.len(), 2);
    assert!(transitioned.iter().all(|claim| {
        claim.status == ClaimStatus::Rejected && claim.system_from == response.commit_seq
    }));
    let closed = state
        .knowledge
        .claim_versions
        .iter()
        .filter(|claim| claim.system_to == Some(response.commit_seq))
        .count();
    assert_eq!(closed, 2);
    drop(state);
    let audits = db.audit("tenant-a", 0, 10).unwrap();
    let outbox = db.outbox("tenant-a", 0, 10).unwrap();
    assert_eq!(audits.len(), 3);
    assert_eq!(audits.last().unwrap().action, "claim.batch_transition");
    assert_eq!(audits.last().unwrap().object_ids.len(), 2);
    assert_eq!(outbox.len(), 3);
    assert_eq!(outbox.last().unwrap().aggregate_id, response.resource_id);
    drop(db);

    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.verify().unwrap().commit_seq, 3);
    let state = reopened.state.read().unwrap();
    assert!(
        state
            .knowledge
            .claims
            .values()
            .all(|claim| { claim.status == ClaimStatus::Rejected && claim.system_from == 3 })
    );
}

#[test]
fn sixty_four_is_accepted_and_sixty_five_is_rejected_before_wal() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let items = create_claims(&db, 64);
    let accepted = db
        .transition_claims_batch("tenant-a", "boundary-64", &request(items))
        .unwrap();
    assert_eq!(accepted.commit_seq, 65);

    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let items = create_claims(&db, 65);
    let before = wal_bytes(directory.path());
    let before_head = db.metrics().unwrap().commit_seq;
    assert!(matches!(
        db.transition_claims_batch("tenant-a", "boundary-65", &request(items)),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, before_head);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(before_head));
    assert_eq!(wal_bytes(directory.path()), before);
}

#[test]
fn duplicate_and_late_stale_target_cannot_partially_commit() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut items = create_claims(&db, 2);
    let duplicate = vec![items[0].clone(), items[0].clone()];
    let before = wal_bytes(directory.path());
    assert!(matches!(
        db.transition_claims_batch("tenant-a", "duplicate", &request(duplicate)),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(wal_bytes(directory.path()), before);

    items.sort_by(|left, right| left.claim_id.cmp(&right.claim_id));
    items[1].expected_system_from = u64::MAX;
    let online = db.transition_claims_batch("tenant-a", "late-stale", &request(items.clone()));
    assert!(matches!(online, Err(Error::Conflict(_))));
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(wal_bytes(directory.path()), before);
    assert!(
        db.state
            .read()
            .unwrap()
            .knowledge
            .claims
            .values()
            .all(|claim| { claim.status == ClaimStatus::Verified && claim.system_to.is_none() })
    );

    let record = batch_record(items);
    let durable = DurableRecord::Management(Box::new(record.clone()));
    assert!(matches!(
        db.prepare_storage_record(&durable),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(db.storage.head().unwrap(), CommitSeq(2));
    let mut state = db.state.write().unwrap();
    let versions = state.knowledge.claim_versions.clone();
    let statistics = state.catalog.statistics.clone();
    assert!(matches!(
        apply_management_record(&mut state, record),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(state.commit_seq, 2);
    assert_eq!(state.knowledge.claim_versions.len(), versions.len());
    assert!(
        state
            .knowledge
            .claim_versions
            .iter()
            .zip(&versions)
            .all(|(left, right)| left.id == right.id && left.system_to == right.system_to)
    );
    assert_eq!(state.catalog.statistics, statistics);
}

#[test]
fn storage_and_retention_resource_limits_reject_before_wal() {
    let storage_directory = tempfile::tempdir().unwrap();
    // Seed under the normal cap: creating a Knowledge transaction now also
    // projects three identities. The limit under test remains five rows.
    let seed = Database::open(DatabaseConfig::new(storage_directory.path())).unwrap();
    let items = create_claims(&seed, 2);
    seed.checkpoint().unwrap();
    drop(seed);
    let mut storage_config = DatabaseConfig::new(storage_directory.path());
    storage_config.storage.max_batch_rows = 5;
    let db = Database::open(storage_config).unwrap();
    let before = wal_bytes(storage_directory.path());
    assert!(matches!(
        db.transition_claims_batch("tenant-a", "storage-limit", &request(items)),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(2));
    assert_eq!(wal_bytes(storage_directory.path()), before);

    let retention_directory = tempfile::tempdir().unwrap();
    let mut retention_config = DatabaseConfig::new(retention_directory.path());
    retention_config
        .retention_runtime
        .maximum_delta_mutations_per_commit = 1;
    let db = Database::open(retention_config).unwrap();
    let items = create_claims(&db, 2);
    let before = wal_bytes(retention_directory.path());
    assert!(matches!(
        db.transition_claims_batch("tenant-a", "retention-limit", &request(items)),
        Err(Error::Backpressure { code, .. }) if code == "CLAIM_BATCH_RETENTION_LIMIT"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(2));
    assert_eq!(wal_bytes(retention_directory.path()), before);
}

#[test]
fn batch_transition_backup_restores_closed_and_current_versions() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let backup = root.path().join("backup");
    let db = Database::open(DatabaseConfig::new(&source)).unwrap();
    let items = create_claims(&db, 2);
    let response = db
        .transition_claims_batch("tenant-a", "backup-batch", &request(items))
        .unwrap();
    let manifest = db.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, response.commit_seq);
    drop(db);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, response.commit_seq);
    let state = restored.state.read().unwrap();
    assert_eq!(state.knowledge.claims.len(), 2);
    assert!(state.knowledge.claims.values().all(|claim| {
        claim.status == ClaimStatus::Rejected && claim.system_from == response.commit_seq
    }));
    assert_eq!(
        state
            .knowledge
            .claim_versions
            .iter()
            .filter(|claim| claim.system_to == Some(response.commit_seq))
            .count(),
        2
    );
}

fn batch_record(transitions: Vec<ClaimBatchTransitionItem>) -> ManagementRecord {
    let ids = transitions
        .iter()
        .map(|item| item.claim_id.clone())
        .collect();
    let batch_id =
        claim_batch_transition::batch_resource_id("tenant-a", &transitions, ClaimStatus::Rejected)
            .unwrap();
    ManagementRecord {
        format_version: 1,
        commit_seq: 3,
        committed_at: 3,
        tenant_id: "tenant-a".into(),
        idempotency_key: "corrupt-batch".into(),
        operation: ManagementOperation::ClaimBatchTransition {
            transitions,
            new_status: ClaimStatus::Rejected,
            reason: "test corruption".into(),
        },
        audit: AuditEvent {
            id: "audit:batch".into(),
            tenant_id: "tenant-a".into(),
            action: "claim.batch_transition".into(),
            subject: "test".into(),
            object_ids: ids,
            outcome: "rejected".into(),
            timestamp: 3,
            commit_seq: 3,
            hook: None,
        },
        outbox: OutboxEvent {
            id: "outbox:batch".into(),
            tenant_id: "tenant-a".into(),
            event_type: "claim.batch_transitioned".into(),
            aggregate_id: batch_id,
            commit_seq: 3,
            created_at: 3,
            hook: None,
        },
    }
}
