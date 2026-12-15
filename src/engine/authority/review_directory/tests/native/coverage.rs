use super::*;

#[test]
fn non_observation_commits_start_and_advance_v4_through_wal_replay() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let db = Database::open(cfg.clone()).unwrap();
    for seq in [1, 2] {
        let request = serde_json::from_value(serde_json::json!({
            "id": format!("coverage-resource-{seq}"),
            "payload": {"kind": "resource", "iri": "urn:coverage-resource", "scope": "test"},
        }))
        .unwrap();
        let response = db
            .upsert_resource("tenant-review", &format!("resource-{seq}"), &request)
            .unwrap();
        assert_eq!(response.commit_seq, seq);
        assert_covered(&db, seq);
        let snapshot = db.storage.snapshot(CommitSeq(seq)).unwrap();
        assert!(snapshot.scan_type(format::TYPE_URL).unwrap().is_empty());
    }
    drop(db);
    let db = Database::open(cfg).unwrap();
    assert_covered(&db, 2);
    assert_eq!(db.verify().unwrap().commit_seq, 2);
}

fn source_records() -> [DurableRecord; 2] {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(config(root.path())).unwrap();
    db.ingest("tenant-review", "first", input(0.7)).unwrap();
    db.ingest("tenant-review", "second", input(0.7)).unwrap();
    [stored_record(&db, 1), stored_record(&db, 2)]
}

fn persisted_prefix(
    cfg: &DatabaseConfig,
    records: &[DurableRecord],
    mut revise: impl FnMut(u64, &mut MutationBatch),
) {
    drop(Database::open(cfg.clone()).unwrap());
    let (mut wal, existing) = Wal::open(&cfg.data_dir).unwrap();
    assert!(existing.is_empty());
    let storage = LocalStorage::open(&cfg.data_dir).unwrap();
    for record in records {
        let seq = record.commit_seq();
        let authority = AuthorityRepository::capture_authority(&storage, seq - 1, seq - 1).unwrap();
        let mut batch = storage_record_batch(record, true, authority.as_ref()).unwrap();
        revise(seq, &mut batch);
        let prepared = storage.prepare(&batch).unwrap();
        wal.append(record).unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .unwrap();
    }
    storage
        .checkpoint(CommitSeq(records.last().unwrap().commit_seq()))
        .unwrap();
}

#[test]
fn legacy_prefix_and_old_writer_gap_backfill_only_on_writable_open() {
    let records = source_records();
    for gap in [1, 2] {
        let root = tempfile::tempdir().unwrap();
        let cfg = config(root.path());
        persisted_prefix(&cfg, &records, |seq, batch| {
            if seq >= gap {
                let proof = coverage::key(seq).unwrap();
                batch.mutations.retain(|mutation| {
                    mutation.resource_id != proof && mutation.type_url != format::TYPE_URL
                });
            }
        });
        let manifest = root.path().join("base/MANIFEST.json");
        let before = (wal_bytes(root.path()), fs::read(&manifest).unwrap());
        let mut readonly = cfg.clone();
        readonly.access_mode = DatabaseAccessMode::ReadOnlyReplica;
        let db = Database::open(readonly).unwrap();
        assert_eq!(db.verify().unwrap().commit_seq, 2);
        assert_uncovered(&db, 2);
        drop(db);
        assert_eq!(
            (wal_bytes(root.path()), fs::read(&manifest).unwrap()),
            before
        );

        let db = Database::open(cfg).unwrap();
        assert_covered(&db, 2);
        assert_eq!(wal_bytes(root.path()), before.0);
        assert_eq!(
            db.storage
                .snapshot(CommitSeq(2))
                .unwrap()
                .scan_type(format::TYPE_URL)
                .unwrap()
                .len(),
            2
        );
        let response = db.ingest("tenant-review", "after-gap", input(0.7)).unwrap();
        assert_eq!(response.commit_seq, 3);
        let new = current(&db, "tenant-review", &response.external_observation_id);
        let snapshot = db.storage.snapshot(CommitSeq(3)).unwrap();
        assert!(snapshot.get_row(&key(&new)).unwrap().is_some());
        assert_eq!(
            snapshot
                .get_row(&coverage::key(1).unwrap())
                .unwrap()
                .is_some(),
            gap == 2
        );
        assert_covered(&db, 3);
        assert_eq!(db.verify().unwrap().commit_seq, 3);
    }
}

fn assert_uncovered(db: &Database, head: u64) {
    let authority = AuthorityRepository::capture_authority(&db.storage, head, head).unwrap();
    assert!(
        authority
            .review_directory_prefix(authority.projection_source().unwrap())
            .unwrap()
            .is_none()
    );
}

#[test]
fn rechecksummed_wrong_source_blocks_new_preparation_and_both_recovery_modes() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let records = source_records();
    persisted_prefix(&cfg, &records[..1], |seq, batch| {
        let key = coverage::key(seq).unwrap();
        let proof = batch
            .mutations
            .iter_mut()
            .find(|mutation| mutation.resource_id == key)
            .unwrap();
        damage_source(proof);
    });
    let before = wal_bytes(root.path());
    let storage = LocalStorage::open(root.path()).unwrap();
    let authority = AuthorityRepository::capture_authority(&storage, 1, 1).unwrap();
    assert!(matches!(
        storage_record_batch(&records[1], true, authority.as_ref()),
        Err(Error::Corruption { .. })
    ));
    drop(authority);
    drop(storage);
    for mode in [
        DatabaseAccessMode::ReadWrite,
        DatabaseAccessMode::ReadOnlyReplica,
    ] {
        let mut attempt = cfg.clone();
        attempt.access_mode = mode;
        assert!(matches!(
            Database::open(attempt),
            Err(Error::Corruption { .. })
        ));
        assert_eq!(wal_bytes(root.path()), before);
    }
}

fn damage_source(proof: &mut Mutation) {
    proof.payload[52] ^= 0x80;
    let crc = cognivium_common::checksum::hash(&proof.payload[..84]);
    proof.payload[84..].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn wrong_source_inserted_after_open_fails_verify_without_advancing_checkpoint_anchor() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    let records = source_records();
    let mut damaged_proof = None;
    let db = Database::open(cfg).unwrap();
    append_and_apply_legacy_record(&db, &records[0], |seq, batch| {
        let key = coverage::key(seq).unwrap();
        let index = batch
            .mutations
            .iter()
            .position(|mutation| mutation.resource_id == key)
            .unwrap();
        let mut proof = batch.mutations.remove(index);
        damage_source(&mut proof);
        damaged_proof = Some(proof);
    });
    assert_uncovered(&db, 1);
    assert_eq!(db.verify().unwrap().commit_seq, 1);
    db.storage
        .augment_history(
            CommitSeq(1),
            [Ok(cognivium_storage_api::HistoryMutation {
                commit_seq: CommitSeq(1),
                mutation: damaged_proof.unwrap(),
            })],
        )
        .unwrap();
    let before = db.wal.lock().unwrap().snapshot().retention_anchor;
    assert!(matches!(db.verify(), Err(Error::Corruption { .. })));
    assert!(matches!(db.checkpoint(), Err(Error::Corruption { .. })));
    assert_eq!(db.wal.lock().unwrap().snapshot().retention_anchor, before);
}

fn append_legacy_record(
    db: &Database,
    record: &DurableRecord,
    revise: impl FnOnce(u64, &mut MutationBatch),
) {
    let seq = record.commit_seq();
    let authority = AuthorityRepository::capture_authority(&db.storage, seq - 1, seq - 1).unwrap();
    let mut batch = storage_record_batch(record, true, authority.as_ref()).unwrap();
    revise(seq, &mut batch);
    let prepared = db.storage.prepare(&batch).unwrap();
    db.wal.lock().unwrap().append(record).unwrap();
    db.storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

// These fixtures deliberately edit only the old physical projection. Live
// logical apply still needs the same pre-WAL owners as an ordinary commit.
// Tail-only crash fixtures keep using append_legacy_record without State apply.
fn append_and_apply_legacy_record(
    db: &Database,
    record: &DurableRecord,
    revise: impl FnOnce(u64, &mut MutationBatch),
) {
    let DurableRecord::Knowledge(knowledge) = record else {
        panic!("legacy live fixture requires a Knowledge record");
    };
    let (history, observation) = {
        let state = db.state.read().unwrap();
        (
            state
                .knowledge
                .reserve_history_admission(
                    crate::engine::history_admission::appended_versions(record).unwrap(),
                )
                .unwrap(),
            state
                .knowledge
                .observations
                .prepare(state.commit_seq, knowledge, None)
                .unwrap(),
        )
    };
    append_legacy_record(db, record, revise);
    let mut state = db.state.write().unwrap();
    if let Some(history) = history {
        state.knowledge.install_history_admission(history).unwrap();
    }
    state.knowledge.observations.install(observation).unwrap();
    apply_durable_record(&mut state, record.clone()).unwrap();
}

fn strip_directory(seq: u64, batch: &mut MutationBatch) {
    let proof = coverage::key(seq).unwrap();
    batch
        .mutations
        .retain(|mutation| mutation.resource_id != proof && mutation.type_url != format::TYPE_URL);
}

#[test]
fn pack_and_wal_tail_rebuild_every_historical_locator_and_survive_reopen() {
    let source = tempfile::tempdir().unwrap();
    let src = Database::open(config(source.path())).unwrap();
    let a = src.ingest("tenant-review", "first", input(0.7)).unwrap();
    src.ingest("tenant-review", "second", input(0.7)).unwrap();
    src.promote(
        "tenant-review",
        &a.external_observation_id,
        "promote",
        &PromotionRequest {
            expected_commit_seq: a.commit_seq,
            reviewer: "fixture".into(),
            reason: "accepted".into(),
        },
    )
    .unwrap();
    src.ingest("tenant-other", "third", input(0.95)).unwrap();

    let target = tempfile::tempdir().unwrap();
    let cfg = config(target.path());
    let legacy = Database::open(cfg.clone()).unwrap();
    for seq in 1..=2 {
        let record = stored_record(&src, seq);
        append_and_apply_legacy_record(&legacy, &record, strip_directory);
    }
    assert_eq!(legacy.checkpoint().unwrap().retention_anchor, 2);
    for seq in 3..=4 {
        // A modern tail can contain directory rows without a prefix proof.
        append_legacy_record(&legacy, &stored_record(&src, seq), |_, _| {});
    }
    drop(legacy);
    let before = wal_bytes(target.path());
    let migrated = Database::open(cfg.clone()).unwrap();
    assert_eq!(migrated.recovery_stats.recovery_pack_records, 2);
    assert_eq!(migrated.recovery_stats.retained_wal_records, 2);
    assert_eq!(wal_bytes(target.path()), before);
    assert_covered(&migrated, 4);
    for seq in 1..=4 {
        let expected = src
            .storage
            .snapshot(CommitSeq(seq))
            .unwrap()
            .scan_type(format::TYPE_URL)
            .unwrap();
        let actual = migrated
            .storage
            .snapshot(CommitSeq(seq))
            .unwrap()
            .scan_type(format::TYPE_URL)
            .unwrap();
        assert_eq!(actual, expected, "locator history at {seq}");
    }
    assert_eq!(migrated.verify().unwrap().commit_seq, 4);
    let manifest = target.path().join("base/MANIFEST.json");
    let migrated_manifest = fs::read(&manifest).unwrap();
    drop(migrated);
    let reopened = Database::open(cfg).unwrap();
    assert_covered(&reopened, 4);
    assert_eq!(fs::read(manifest).unwrap(), migrated_manifest);
}

#[test]
fn nonempty_history_without_observations_proves_an_empty_directory() {
    let source = tempfile::tempdir().unwrap();
    let src = Database::open(config(source.path())).unwrap();
    let request = serde_json::from_value(serde_json::json!({
        "id": "legacy-resource", "payload": {"kind": "resource", "iri": "urn:legacy-resource", "scope": "test"},
    })).unwrap();
    src.upsert_resource("tenant-review", "resource", &request)
        .unwrap();
    let target = tempfile::tempdir().unwrap();
    let cfg = config(target.path());
    persisted_prefix(&cfg, &[stored_record(&src, 1)], strip_directory);
    let db = Database::open(cfg).unwrap();
    assert_covered(&db, 1);
    assert!(
        db.storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .scan_type(format::TYPE_URL)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn unexpected_physical_locator_fails_startup_without_publishing_coverage() {
    let root = tempfile::tempdir().unwrap();
    let cfg = config(root.path());
    persisted_prefix(&cfg, &source_records()[..1], |seq, batch| {
        strip_directory(seq, batch);
        batch.mutations.push(Mutation {
            resource_id: ResourceId::parse("system:observation-review:1:unexpected").unwrap(),
            type_url: format::TYPE_URL.into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: vec![1, 2, 3],
        });
    });
    let manifest = root.path().join("base/MANIFEST.json");
    let before = (wal_bytes(root.path()), fs::read(&manifest).unwrap());
    assert!(
        matches!(Database::open(cfg), Err(Error::Corruption { reason, .. }) if reason.contains("no reconstructed version"))
    );
    assert_eq!(
        (wal_bytes(root.path()), fs::read(manifest).unwrap()),
        before
    );
    let storage = LocalStorage::open(root.path()).unwrap();
    assert!(
        storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get_row(&coverage::key(1).unwrap())
            .unwrap()
            .is_none()
    );
}

#[test]
fn backfill_checks_source_deadline_and_shared_memory_before_manifest_switch() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(config(root.path())).unwrap();
    let record = source_records().into_iter().next().unwrap();
    append_legacy_record(&db, &record, strip_directory);
    db.storage.checkpoint(CommitSeq(1)).unwrap();
    let authority = AuthorityRepository::capture_authority(&db.storage, 1, 1).unwrap();
    let expected = authority.projection_source().unwrap();
    let runtime = db.projection_migration.as_ref().unwrap();
    let mut shape = authority::ReviewDirectoryEventShape::default();
    shape.observe(&record).unwrap();
    let manifest = root.path().join("base/MANIFEST.json");
    let before = fs::read(&manifest).unwrap();
    let mut unexpected_visit =
        |_: &mut dyn FnMut(DurableRecord) -> Result<()>| panic!("rejected backfill read history");
    assert!(matches!(
        authority::backfill_review_directory(
            &db.storage,
            runtime,
            &shape,
            expected,
            &mut unexpected_visit,
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    let memory = runtime.memory();
    let usage = memory.usage();
    let charged = memory.reserve(usage.limit - usage.used).unwrap();
    assert!(matches!(
        authority::backfill_review_directory(
            &db.storage,
            runtime,
            &shape,
            expected,
            &mut unexpected_visit,
            runtime.deadline()
        ),
        Err(Error::Backpressure { .. })
    ));
    drop(charged);
    let mut changed = record.clone();
    let DurableRecord::Knowledge(record) = &mut changed else {
        unreachable!()
    };
    record
        .observation
        .input
        .text
        .push_str(" changed after recovery");
    let mut visit = |visitor: &mut dyn FnMut(DurableRecord) -> Result<()>| visitor(changed.clone());
    assert!(matches!(
        authority::backfill_review_directory(&db.storage, runtime, &shape, expected, &mut visit, runtime.deadline()),
        Err(Error::Corruption { reason, .. }) if reason.contains("source changed")
    ));
    assert_eq!(fs::read(manifest).unwrap(), before);
    assert_uncovered(&db, 1);
}

pub(super) fn assert_legacy_backfill_matches(src: &Database, head: u64) {
    let target = tempfile::tempdir().unwrap();
    let cfg = config(target.path());
    let records = (1..=head)
        .map(|seq| stored_record(src, seq))
        .collect::<Vec<_>>();
    persisted_prefix(&cfg, &records, strip_directory);
    let migrated = Database::open(cfg).unwrap();
    assert_covered(&migrated, head);
    for seq in 1..=head {
        assert_eq!(
            migrated
                .storage
                .snapshot(CommitSeq(seq))
                .unwrap()
                .scan_type(format::TYPE_URL)
                .unwrap(),
            src.storage
                .snapshot(CommitSeq(seq))
                .unwrap()
                .scan_type(format::TYPE_URL)
                .unwrap(),
            "legacy expiry directory at {seq}"
        );
    }
}
