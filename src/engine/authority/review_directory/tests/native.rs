use super::*;
use crate::engine::test_tempdir as tempfile;

#[path = "native/coverage.rs"]
mod prefix;

fn config(path: &Path) -> DatabaseConfig {
    let mut config = test_config::bounded_database_fixture(path);
    config.observation_quarantine = observation_quarantine::ObservationQuarantineConfig {
        review_ttl: None,
        rejected_ttl: None,
    };
    config
}
fn current(db: &Database, tenant: &str, id: &str) -> Observation {
    let head = db.storage.head().unwrap().0;
    AuthorityRepository::capture_authority(&db.storage, head, head)
        .unwrap()
        .observation(tenant, id)
        .unwrap()
}
fn assert_covered(db: &Database, head: u64) {
    assert!(head > 0);
    let snapshot = AuthorityRepository::capture_authority(&db.storage, head, head).unwrap();
    let source = snapshot.projection_source().unwrap();
    assert!(snapshot.review_directory_prefix(source).unwrap().is_some());
}
fn wal_bytes(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![path.join("wal")];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                pending.push(entry.path());
            } else {
                files.insert(entry.path(), fs::read(entry.path()).unwrap());
            }
        }
    }
    files
}

#[test]
fn actual_knowledge_writes_all_live_statuses_without_ttl_and_keeps_tenants_distinct() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(config(root.path())).unwrap();
    let mut rejected = input(0.95);
    rejected.valid_to = Some(0);
    let created = [
        db.ingest("tenant-review", "review", input(0.7)).unwrap(),
        db.ingest("tenant-review", "rejected", rejected).unwrap(),
        db.ingest("tenant-review", "committed", input(0.95))
            .unwrap(),
        db.ingest("tenant-other", "review", input(0.7)).unwrap(),
    ];
    let snapshot = db.storage.snapshot(CommitSeq(4)).unwrap();
    for (index, response) in created.iter().enumerate() {
        let tenant = if index == 3 {
            "tenant-other"
        } else {
            "tenant-review"
        };
        let object = current(&db, tenant, &response.external_observation_id);
        assert!(object.quarantine.is_none());
        let row = snapshot.get_row(&key(&object)).unwrap().unwrap();
        let decoded = decode(&row, &object, 4);
        assert_eq!(decoded.stamp.commit_seq, response.commit_seq);
        assert_eq!(decoded.stamp.status, status(response.status));
        assert_eq!(row.payload.len(), format::FIXED_BYTES + object.id.len());
    }
    assert_eq!(snapshot.scan_type(format::TYPE_URL).unwrap().len(), 4);
    assert_covered(&db, 4);
    assert!(db.verify().is_ok());
}

#[test]
fn actual_promotion_replaces_current_key_and_pinned_snapshot_retains_original_locator() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(config(root.path())).unwrap();
    let created = db.ingest("tenant-review", "review", input(0.7)).unwrap();
    let previous = current(&db, "tenant-review", &created.external_observation_id);
    let old = db.storage.snapshot(CommitSeq(1)).unwrap();
    let promoted = db
        .promote(
            "tenant-review",
            &created.external_observation_id,
            "promote",
            &PromotionRequest {
                expected_commit_seq: created.commit_seq,
                reviewer: "reviewer".into(),
                reason: "accepted".into(),
            },
        )
        .unwrap();
    let next = current(&db, "tenant-review", &created.external_observation_id);
    assert_eq!(next.status, ObservationStatus::Committed);
    let snapshot = db.storage.snapshot(CommitSeq(promoted.commit_seq)).unwrap();
    assert!(snapshot.get_row(&key(&previous)).unwrap().is_none());
    assert_eq!(
        decode(
            &snapshot.get_row(&key(&next)).unwrap().unwrap(),
            &next,
            promoted.commit_seq
        )
        .stamp
        .commit_seq,
        promoted.commit_seq
    );
    assert_eq!(
        decode(
            &old.get_row(&key(&previous)).unwrap().unwrap(),
            &previous,
            1
        )
        .stamp
        .commit_seq,
        1
    );
    assert!(old.get_row(&key(&next)).unwrap().is_none());
    assert_eq!(snapshot.scan_type(format::TYPE_URL).unwrap().len(), 1);
}

#[test]
fn actual_expiry_batch_replaces_every_key_at_one_sequence() {
    let root = tempfile::tempdir().unwrap();
    let mut config = config(root.path());
    config.observation_quarantine.review_ttl = Some(Duration::from_secs(1));
    let db = Database::open(config).unwrap();
    let mut previous = Vec::new();
    for index in 0..3 {
        let response = db
            .ingest("tenant-review", &format!("expiry-{index}"), input(0.7))
            .unwrap();
        previous.push(current(
            &db,
            "tenant-review",
            &response.external_observation_id,
        ));
    }
    let cutoff = previous
        .iter()
        .map(|o| o.quarantine.as_ref().unwrap().expires_at)
        .max()
        .unwrap();
    while now_millis() < cutoff {
        std::thread::sleep(Duration::from_millis(5));
    }
    let old = db.storage.snapshot(CommitSeq(3)).unwrap();
    let result = db
        .reap_expired_observations(
            "tenant-review",
            &ObservationQuarantineReapRequest {
                cutoff: Some(cutoff),
                max_items: 3,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!((result.reaped, result.last_commit_seq), (3, Some(4)));
    let snapshot = db.storage.snapshot(CommitSeq(4)).unwrap();
    for previous in previous {
        let next = current(&db, "tenant-review", &previous.id);
        assert_eq!(next.status, ObservationStatus::Expired);
        assert!(snapshot.get_row(&key(&previous)).unwrap().is_none());
        assert_eq!(
            decode(&snapshot.get_row(&key(&next)).unwrap().unwrap(), &next, 4)
                .stamp
                .commit_seq,
            4
        );
        assert!(old.get_row(&key(&previous)).unwrap().is_some());
    }
    assert_eq!(snapshot.scan_type(format::TYPE_URL).unwrap().len(), 3);
    prefix::assert_legacy_backfill_matches(&db, 4);
}

#[test]
fn real_single_expiry_record_projection_survives_wal_replay() {
    let root = tempfile::tempdir().unwrap();
    let mut cfg = config(root.path());
    cfg.observation_quarantine.review_ttl = Some(Duration::from_secs(1));
    let db = Database::open(cfg.clone()).unwrap();
    let response = db.ingest("tenant-review", "single", input(0.7)).unwrap();
    let previous = current(&db, "tenant-review", &response.external_observation_id);
    let quarantine = previous.quarantine.as_ref().unwrap();
    let timestamp = quarantine.expires_at;
    let record = DurableRecord::Management(Box::new(ManagementRecord {
        format_version: 1,
        commit_seq: 2,
        committed_at: timestamp,
        tenant_id: previous.tenant_id.clone(),
        idempotency_key: format!(
            "{}legacy-single",
            observation_quarantine::internal_idempotency_prefix()
        ),
        operation: ManagementOperation::ExpireObservation {
            observation_id: previous.id.clone(),
            expected_commit_seq: previous.commit_seq,
            expected_status: previous.status,
            expected_expires_at: timestamp,
            expected_policy_version: quarantine.policy_version,
        },
        audit: AuditEvent {
            id: "audit:legacy-single".into(),
            tenant_id: previous.tenant_id.clone(),
            action: "knowledge.observation.expire".into(),
            subject: "fixture".into(),
            object_ids: vec![previous.id.clone()],
            outcome: "expired".into(),
            timestamp,
            commit_seq: 2,
            hook: None,
        },
        outbox: OutboxEvent {
            id: "outbox:legacy-single".into(),
            tenant_id: previous.tenant_id.clone(),
            event_type: "observation.expired".into(),
            aggregate_id: previous.id.clone(),
            commit_seq: 2,
            created_at: timestamp,
            hook: None,
        },
    }));
    let prepared = db.prepare_storage_record(&record).unwrap();
    db.wal.lock().unwrap().append(&record).unwrap();
    db.publish_prepared_record(prepared, 2).unwrap();
    drop(db);
    let reopened = Database::open(cfg).unwrap();
    let next = current(&reopened, "tenant-review", &previous.id);
    assert_eq!(next.status, ObservationStatus::Expired);
    let snapshot = reopened.storage.snapshot(CommitSeq(2)).unwrap();
    assert!(snapshot.get_row(&key(&previous)).unwrap().is_none());
    assert_eq!(
        decode(&snapshot.get_row(&key(&next)).unwrap().unwrap(), &next, 2)
            .stamp
            .commit_seq,
        2
    );
    assert!(reopened.verify().is_ok());
    prefix::assert_legacy_backfill_matches(&reopened, 2);
}

#[test]
fn shared_parent_rejection_precedes_wal_and_same_key_can_commit_after_release() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(config(root.path())).unwrap();
    let record = record(observation(ObservationStatus::ReviewRequired, 1));
    let authority = AuthorityRepository::capture_authority(&db.storage, 0, 0).unwrap();
    let parent = db.resource_governor.retained_memory();
    let before = parent.usage().used;
    let competition = parent
        .reserve(parent.usage().limit - parent.usage().used - 1)
        .unwrap();
    let wal_before = wal_bytes(root.path());
    // Keep the old projection-specific boundary exact. The complete pipeline
    // now admits resident metadata first from this same original parent.
    let projection = owned_storage_record_batch(&record, true, authority.as_ref(), parent);
    assert!(
        matches!(projection, Err(Error::Backpressure {ref code, ..}) if code == "OBSERVATION_REVIEW_DIRECTORY_MEMORY"),
        "actual projection error: {:?}",
        projection.as_ref().err()
    );
    let outcome = db.prepare_storage_record(&record);
    assert!(
        matches!(outcome,Err(Error::Backpressure {ref code,..}) if code=="OBSERVATION_DIRECTORY_MEMORY"),
        "actual preparation error: {:?}",
        outcome.as_ref().err()
    );
    assert_eq!(wal_bytes(root.path()), wal_before);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(0));
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    assert!(db.is_ready());
    drop(competition);
    assert_eq!(parent.usage().used, before);
    drop(authority);
    let response = db
        .ingest("tenant-review", "projection-create", input(0.7))
        .unwrap();
    assert_eq!(response.commit_seq, 1);
    assert!(!response.idempotent_replay);
    assert!(
        db.ingest("tenant-review", "projection-create", input(0.7))
            .unwrap()
            .idempotent_replay
    );
    let object = current(&db, "tenant-review", &response.external_observation_id);
    assert!(
        db.storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get_row(&key(&object))
            .unwrap()
            .is_some()
    );
}

#[test]
fn pending_batch_admits_late_append_then_seals_and_cancel_releases_both_owners() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(config(root.path())).unwrap();
    let authority = AuthorityRepository::capture_authority(&db.storage, 0, 0).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let record = record(observation(ObservationStatus::ReviewRequired, 1));
    let mut batch = owned_storage_record_batch(&record, true, authority.as_ref(), &memory).unwrap();
    batch.batch_mut().unwrap().mutations.push(Mutation {
        resource_id: ResourceId::parse("test:late-history").unwrap(),
        type_url: "test.history".into(),
        schema_version: 1,
        operation: MutationOperation::Put,
        payload: vec![3; 8192],
    });
    let count = batch.batch().unwrap().mutations.len();
    let retained = memory.usage().used;
    assert!(retained > 8192);
    assert!(batch.batch_mut().is_err());
    assert_eq!(batch.batch().unwrap().mutations.len(), count);
    assert_eq!(memory.usage().used, retained);
    let prepared = db.storage.prepare(batch.batch().unwrap()).unwrap();
    assert_eq!(db.storage.head().unwrap(), CommitSeq(0));
    drop(batch);
    assert_eq!(memory.usage().used, 0);
    assert!(
        db.storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
    drop(prepared);
    assert!(
        !db.storage
            .maintenance_snapshot()
            .unwrap()
            .prepared_write_pending
    );
}

#[test]
fn failed_final_admission_fences_pending_batch_without_leaking_projection_memory() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(config(root.path())).unwrap();
    let authority = AuthorityRepository::capture_authority(&db.storage, 0, 0).unwrap();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let record = record(observation(ObservationStatus::ReviewRequired, 1));
    let mut batch = owned_storage_record_batch(&record, true, authority.as_ref(), &memory).unwrap();
    let competition = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    assert!(
        matches!(batch.batch(),Err(Error::Backpressure {ref code,..}) if code=="OBSERVATION_REVIEW_DIRECTORY_MEMORY")
    );
    assert!(batch.batch_mut().is_err());
    assert!(matches!(batch.batch(), Err(Error::Conflict(_))));
    drop(competition);
    drop(batch);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(0));
}

#[test]
fn locator_rows_survive_checkpoint_backup_and_own_readonly_instance() {
    let root = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup");
    let db = Database::open(config(root.path())).unwrap();
    let response = db.ingest("tenant-review", "backup", input(0.7)).unwrap();
    let expected = current(&db, "tenant-review", &response.external_observation_id);
    db.checkpoint().unwrap();
    db.backup(&backup).unwrap();
    drop(db);
    for path in [root.path(), backup.as_path()] {
        let mut cfg = config(path);
        cfg.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let db = Database::open(cfg).unwrap();
        let snapshot = db.storage.snapshot(CommitSeq(1)).unwrap();
        let row = snapshot.get_row(&key(&expected)).unwrap().unwrap();
        assert_eq!(decode(&row, &expected, 1).id, expected.id);
        assert_covered(&db, 1);
        assert!(db.verify().is_ok());
    }
}
