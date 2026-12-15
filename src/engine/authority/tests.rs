use super::*;
use cognivium_storage_columnar::PayloadCompression;

#[test]
fn epoch2_and_epoch3_coverage_and_source_chain_are_canonical_and_fail_closed() {
    let mut source = ProjectionSourceDigest::empty();
    assert_eq!(source.head(), 0);
    source.append_digest(1, [0x11; 32]).unwrap();
    source.append_digest(2, [0x22; 32]).unwrap();
    assert_eq!(source.head(), 2);
    let coverage = CoverageV2 {
        head: 2,
        domains_digest: domains_digest(),
        source_digest: source.digest(),
    };
    let encoded = encode_coverage_v2(coverage).unwrap();
    let golden = encoded
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(
        golden,
        "43474f50435630320200020002000000000000008f15c7be29f388c2ed52e2c625b62ec20a5a4969fbbef9c3c665db37b8364f30d7d4d7d133344312aa78388535eb223d1be8ea1bdc46d01a42abaa90769e4302edab3947"
    );
    assert_eq!(encoded.len(), 88);
    assert_eq!(decode_coverage_v2(&encoded).unwrap(), coverage);
    assert_eq!(
        coverage_v2_mutation(2, source.digest()).unwrap().payload,
        encoded
    );

    let resumed = ProjectionSourceDigest::resume(2, source.digest());
    assert_eq!(resumed, source);
    assert!(source.append_digest(4, [0x44; 32]).is_err());
    for offset in [0, 8, 10, 12, 20, 52, 84, 87] {
        let mut corrupt = encoded.clone();
        corrupt[offset] ^= 0x80;
        assert!(decode_coverage_v2(&corrupt).is_err(), "offset {offset}");
    }
    assert!(decode_coverage_v2(&encoded[..87]).is_err());

    let coverage_v3 = CoverageV3 {
        head: 2,
        domains_digest: domains_v3_digest(),
        source_digest: source.digest(),
    };
    let encoded_v3 = encode_coverage_v3(coverage_v3).unwrap();
    assert_eq!(encoded_v3.len(), 88);
    assert_eq!(decode_coverage_v3(&encoded_v3).unwrap(), coverage_v3);
    assert_ne!(coverage_v3.domains_digest, coverage.domains_digest);
    assert_eq!(
        coverage_v3_mutation(2, source.digest()).unwrap().payload,
        encoded_v3
    );
    for offset in [0, 8, 10, 12, 20, 52, 84, 87] {
        let mut corrupt = encoded_v3.clone();
        corrupt[offset] ^= 0x80;
        assert!(decode_coverage_v3(&corrupt).is_err(), "offset {offset}");
    }
    assert!(decode_coverage_v3(&encoded_v3[..87]).is_err());
}

fn request(id: &str, version: Option<u64>, value: &str) -> ResourceWriteRequest {
    serde_json::from_value(serde_json::json!({
        "id": id, "expected_version": version,
        "payload": {"kind": "resource", "iri": value, "scope": "authority-test"}
    }))
    .unwrap()
}

fn observation() -> ObservationInput {
    serde_json::from_value(serde_json::json!({
        "subject": "entity:a", "predicate": "knows", "object": {"type":"resource","value":"entity:b"},
        "valid_from":0,"confidence":0.95,"text":"authority claim","embedding":[1.0,0.0],
        "evidence":{"artifact_uri":"urn:test","content_hash":"sha256:test","locator":"line:1","trust":0.9}
    })).unwrap()
}

fn populate(db: &Database) -> String {
    db.upsert_resource("tenant-a", "r1", &request("r", None, "urn:one"))
        .unwrap();
    db.upsert_resource("tenant-a", "r2", &request("r", Some(1), "urn:two"))
        .unwrap();
    let claim = db
        .ingest("tenant-a", "c1", observation())
        .unwrap()
        .claim_ids[0]
        .clone();
    db.transition_claim(
        "tenant-a",
        &claim,
        "c2",
        &ClaimTransitionRequest {
            expected_system_from: 3,
            new_status: ClaimStatus::Expired,
            superseded_by: None,
            actor: "tester".into(),
            reason: "history".into(),
        },
    )
    .unwrap();
    db.delete_resource(
        "tenant-a",
        "r",
        "r3",
        &DeleteRequest {
            expected_version: 2,
            reason: "history test".into(),
        },
    )
    .unwrap();
    claim
}

fn replay_state(path: &Path) -> State {
    let config = DatabaseConfig::new(path);
    let memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    State::for_retention_recovery(
        &memory,
        config.retention_catalog_limits,
        config.history_directory_limit(),
        config.hook_trust_roots,
        config.hook_trust_snapshot,
    )
    .unwrap()
}

fn assert_history(db: &Database, claim_id: &str) {
    for seq in 0..=5 {
        let resource = db.resource("tenant-a", "r", Some(seq));
        match seq {
            1 => {
                let object = resource.unwrap();
                assert_eq!(object.system_from, 1);
                assert_eq!(object.system_to, Some(2));
                assert_eq!(object.version, 1);
            }
            2..=4 => {
                let object = resource.unwrap();
                assert_eq!(object.system_from, 2);
                assert_eq!(object.system_to, Some(5));
                assert_eq!(object.version, 2);
            }
            _ => assert!(matches!(resource, Err(Error::NotFound))),
        }
        assert!(matches!(
            db.resource("tenant-b", "r", Some(seq)),
            Err(Error::NotFound)
        ));
        let claims = db.current_claims("tenant-a", 1, Some(seq), 10).unwrap();
        if seq == 3 {
            assert_eq!(claims.len(), 1);
            assert_eq!(claims[0].id, claim_id);
            assert_eq!(claims[0].system_to, Some(4));
        } else {
            assert!(claims.is_empty());
        }
        assert!(
            db.current_claims("tenant-b", 1, Some(seq), 10)
                .unwrap()
                .is_empty()
        );
        assert!(
            db.current_claims("tenant-a", -1, Some(seq), 10)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn file_authority_survives_cleared_memory_history_and_reopen() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(directory.path());
        config.storage.columnar.max_cached_row_group_bytes = 1;
        config.storage.columnar.payload_compression = compression;
        let db = Database::open(config.clone()).unwrap();
        let claim = populate(&db);
        db.storage.checkpoint(CommitSeq(5)).unwrap();
        {
            let mut state = db.state.write().unwrap();
            state.resource.resources.clear();
            state.resource.resource_versions.clear();
            state.knowledge.claims.clear();
            state.knowledge.claim_versions.clear();
        }
        let before = db.storage.maintenance_snapshot().unwrap();
        assert_history(&db, &claim);
        let after = db.storage.maintenance_snapshot().unwrap();
        assert!(after.point_gets_total > before.point_gets_total);
        assert!(after.source_read_bytes > before.source_read_bytes);
        assert_eq!(after.row_group_cache_estimated_bytes, 0);
        drop(db);
        let db = Database::open(config).unwrap();
        assert_history(&db, &claim);
    }
}

fn legacy_copy(source: &Path, target: &Path, persisted: u64, conflict: bool) {
    drop(Database::open(test_config::bounded_database_fixture(target)).unwrap());
    let (_, records) = Wal::open(source).unwrap();
    let (mut wal, _) = Wal::open(target).unwrap();
    let mut storage_config = cognivium_storage_local::LocalStorageConfig::default();
    test_config::bounded_storage_fixture(&mut storage_config);
    let storage = LocalStorage::open_with_config(target, storage_config).unwrap();
    for record in records {
        wal.append(&record).unwrap();
        if record.commit_seq() <= persisted {
            let seq = record.commit_seq();
            let mut mutations = vec![put(
                ResourceId::parse(format!("system:wal-record:{seq}")).unwrap(),
                "cognivium.durable_record",
                serde_json::to_vec(&record).unwrap(),
            )];
            if conflict && seq == 1 {
                let mut object = match &record {
                    DurableRecord::Integration(record) => match &record.operation {
                        IntegrationOperation::UpsertResource { object } => object.clone(),
                        _ => panic!("resource fixture expected"),
                    },
                    _ => panic!("integration fixture expected"),
                };
                object
                    .attributes
                    .insert("conflict".into(), serde_json::json!(true));
                mutations.push(object_mutation(&object).unwrap());
            }
            let prepared = storage.prepare(&MutationBatch { mutations }).unwrap();
            storage
                .publish(
                    prepared,
                    CommitReceipt {
                        commit_seq: CommitSeq(seq),
                        durable_lsn: seq,
                    },
                )
                .unwrap();
            if seq == 2 {
                storage.checkpoint(CommitSeq(seq)).unwrap();
            }
        }
    }
    storage.flush_delta().unwrap();
}

#[cfg(feature = "fault-injection")]
const MIGRATION_FAULT_CHILD: &str = "COGNIVIUM_MIGRATION_FAULT_CHILD";
#[cfg(feature = "fault-injection")]
const MIGRATION_FAULT_ROOT: &str = "COGNIVIUM_MIGRATION_FAULT_ROOT";
#[cfg(feature = "fault-injection")]
const MIGRATION_FAULT_INDEX: &str = "COGNIVIUM_MIGRATION_FAULT_INDEX";

#[cfg(feature = "fault-injection")]
fn migration_fault_config(
    path: &Path,
    point: cognivium_external_sort::FaultPoint,
) -> DatabaseConfig {
    let controller = cognivium_external_sort::FaultController::default();
    controller
        .arm(point, 1, cognivium_external_sort::FaultAction::Exit)
        .unwrap();
    let mut config = migration_test_config(path);
    config.projection_migration.scratch_fault_controller = Some(controller);
    config
}

#[cfg(feature = "fault-injection")]
fn migration_test_config(path: &Path) -> DatabaseConfig {
    let mut config = test_config::bounded_database_fixture(path);
    config.projection_migration.sort_policy.run_memory_bytes = 64 * 1024;
    config
        .projection_migration
        .sort_policy
        .maximum_records_per_run = 1;
    config.projection_migration.sort_policy.fan_in = 2;
    config.projection_migration.sort_policy.io_buffer_bytes = 4 * 1024;
    config
}

#[cfg(feature = "fault-injection")]
fn leave_projection_scratch_orphan(path: &Path) {
    use cognivium_external_sort::{
        ExternalSorter, ScratchLimits, ScratchRoot, SortPlan, SortPolicy, SortRecord, SourceShape,
    };
    use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

    let scratch = ScratchRoot::open(
        &path.join("projection-scratch"),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ScratchLimits::default(),
    )
    .unwrap();
    let shape = SourceShape {
        records: 1,
        key_bytes: 1,
        value_bytes: 1,
        maximum_key_bytes: 1,
        maximum_value_bytes: 1,
    };
    let plan = SortPlan::build(shape, SortPolicy::default()).unwrap();
    let memory =
        cognivium_common::SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
    sorter
        .push(SortRecord::new(vec![1], vec![2]).unwrap())
        .unwrap();
    std::mem::forget(sorter.finish().unwrap());
}

#[cfg(feature = "fault-injection")]
#[test]
fn epoch2_process_exit_at_every_sort_and_reconcile_boundary_recovers() {
    use std::process::Command;

    use cognivium_external_sort::FaultPoint;

    if let Some(mode) = std::env::var_os(MIGRATION_FAULT_CHILD) {
        let index = std::env::var(MIGRATION_FAULT_INDEX)
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let point = if mode == "sort" {
            FaultPoint::SORT_MUTATIONS[index]
        } else {
            FaultPoint::RECONCILE_MUTATIONS[index]
        };
        let root = std::env::var_os(MIGRATION_FAULT_ROOT).unwrap();
        let _ = Database::open(migration_fault_config(Path::new(&root), point));
        std::process::exit(91);
    }

    let source = tempfile::Builder::new()
        .prefix(".cognivium-migration-fault-source-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap();
    let source_db = Database::open(test_config::bounded_database_fixture(source.path())).unwrap();
    let expected_claim = populate(&source_db);
    drop(source_db);

    let run_case = |mode: &str, index: usize| {
        let target = tempfile::Builder::new()
            .prefix(".cognivium-migration-fault-target-")
            .tempdir_in(std::env::current_dir().unwrap())
            .unwrap();
        legacy_copy(source.path(), target.path(), 2, false);
        if mode == "reconcile" {
            leave_projection_scratch_orphan(target.path());
        }
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg(
                "engine::authority::tests::epoch2_process_exit_at_every_sort_and_reconcile_boundary_recovers",
            )
            .arg("--nocapture")
            .env(MIGRATION_FAULT_CHILD, mode)
            .env(MIGRATION_FAULT_ROOT, target.path())
            .env(MIGRATION_FAULT_INDEX, index.to_string())
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "{mode}[{index}]");

        let db = Database::open(migration_test_config(target.path())).unwrap();
        assert_history(&db, &expected_claim);
        assert!(!needs_migration(&db.storage, 5).unwrap());
        assert!(
            fs::read_dir(target.path().join("projection-scratch"))
                .unwrap()
                .next()
                .is_none()
        );
    };
    for index in 0..FaultPoint::SORT_MUTATIONS.len() {
        run_case("sort", index);
    }
    for index in 0..FaultPoint::RECONCILE_MUTATIONS.len() {
        run_case("reconcile", index);
    }
}

#[test]
fn record_only_base_run_and_wal_tail_migrate_all_history_idempotently() {
    let source = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    let claim = populate(&db);
    drop(db);
    for persisted in [2, 4, 5] {
        let target = tempfile::tempdir().unwrap();
        legacy_copy(source.path(), target.path(), persisted, false);
        let db = Database::open(DatabaseConfig::new(target.path())).unwrap();
        assert_history(&db, &claim);
        assert!(!needs_migration(&db.storage, 5).unwrap());
        let manifest = fs::read(target.path().join("base/MANIFEST.json")).unwrap();
        drop(db);
        let db = Database::open(DatabaseConfig::new(target.path())).unwrap();
        assert_history(&db, &claim);
        assert_eq!(
            fs::read(target.path().join("base/MANIFEST.json")).unwrap(),
            manifest
        );
    }
}

#[test]
fn epoch2_migration_rebuilds_review_promotion_closure_and_evidence_from_records() {
    let source = tempfile::Builder::new()
        .prefix(".cognivium-epoch2-source-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap();
    let mut input = observation();
    input.confidence = 0.1;
    let source_db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    let staged = source_db.ingest("tenant", "stage", input).unwrap();
    let promoted = source_db
        .promote(
            "tenant",
            &staged.external_observation_id,
            "promote",
            &PromotionRequest {
                expected_commit_seq: 1,
                reviewer: "reviewer".into(),
                reason: "verified".into(),
            },
        )
        .unwrap();
    drop(source_db);

    let target = tempfile::Builder::new()
        .prefix(".cognivium-epoch2-target-")
        .tempdir_in(std::env::current_dir().unwrap())
        .unwrap();
    legacy_copy(source.path(), target.path(), 1, false);
    let mut config = test_config::bounded_database_fixture(target.path());
    config.projection_migration.sort_policy.run_memory_bytes = 64 * 1024;
    config
        .projection_migration
        .sort_policy
        .maximum_records_per_run = 1;
    config.projection_migration.sort_policy.fan_in = 2;
    config.projection_migration.sort_policy.io_buffer_bytes = 4 * 1024;
    config.projection_migration.sort_policy.run_block_bytes = 16 * 1024;
    config.projection_migration.sort_policy.run_compression =
        cognivium_external_sort::RunCompression::Adaptive {
            codec: cognivium_external_sort::RunCodecKey::lz4_fast(),
            probe: cognivium_page_codec::CompressionProbeKey::sampled_correlation(),
            minimum_savings_bps: 1_250,
        };
    let db = Database::open(config.clone()).unwrap();
    let before = AuthorityRepository::capture_authority(&db.storage, 2, 1).unwrap();
    assert_eq!(
        before
            .observation("tenant", &staged.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::ReviewRequired
    );
    let after = AuthorityRepository::capture_authority(&db.storage, 2, 2).unwrap();
    assert_eq!(
        after
            .observation("tenant", &staged.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::Committed
    );
    let claim = after.claims("tenant", 1, 1).unwrap().pop().unwrap();
    assert_eq!(claim.id, promoted.claim_ids[0]);
    assert!(after.evidence("tenant", &claim.evidence_ids[0]).is_ok());
    let coverage = db
        .storage
        .snapshot(CommitSeq(2))
        .unwrap()
        .get_row(&coverage_v2_key(2))
        .unwrap()
        .unwrap();
    assert_eq!(decode_coverage_v2(&coverage.payload).unwrap().head, 2);
    let metrics = db.metrics().unwrap();
    let migration_memory = metrics.projection_migration_memory;
    let migration = metrics.projection_migration_execution;
    assert_eq!(migration_memory.used, 0);
    assert!(migration_memory.peak >= 512 * 1024);
    assert!(migration.attempted && migration.completed);
    assert_eq!(migration.source_head, 2);
    assert_eq!(migration.source_rescan_passes, 1);
    // Four original domain events plus four fixed security identity events.
    assert_eq!(migration.event_shape.unwrap().records, 8);
    assert!(migration.physical_shape.unwrap().records >= 5);
    let event_plan = migration.event_plan.unwrap();
    let physical_plan = migration.physical_plan.unwrap();
    let io = migration.external_sort_io.unwrap();
    assert_eq!(event_plan.initial_runs, 8);
    assert!(event_plan.merge_passes >= 2);
    assert!(physical_plan.initial_runs >= 5);
    assert!(physical_plan.merge_passes >= 2);
    assert_eq!(event_plan.run_block_bytes, 16 * 1024);
    assert!(matches!(
        event_plan.run_compression,
        cognivium_external_sort::RunCompression::Adaptive { .. }
    ));
    assert!(event_plan.maximum_decoded_block_bytes >= event_plan.run_block_bytes as u64);
    assert!(event_plan.maximum_run_blocks >= event_plan.initial_runs as u64);
    assert!(event_plan.maximum_run_body_bytes > 0);
    assert!(event_plan.admitted_main_memory_bytes >= event_plan.maximum_operation_memory_bytes);
    assert!(event_plan.codec_session_bytes > 0);
    assert!(
        event_plan.maximum_encoded_candidate_bytes
            >= event_plan.maximum_persisted_encoded_block_bytes
    );
    assert_eq!(
        migration.pipeline_memory_upper_bytes,
        event_plan.admitted_main_memory_bytes + physical_plan.admitted_main_memory_bytes
    );
    assert_eq!(
        migration.pipeline_codec_session_upper_bytes,
        event_plan.codec_session_bytes + physical_plan.codec_session_bytes
    );
    assert_eq!(
        migration.pipeline_retained_memory_upper_bytes,
        migration.pipeline_memory_upper_bytes + migration.pipeline_codec_session_upper_bytes
    );
    assert_eq!(
        migration.pipeline_scratch_upper_bytes,
        event_plan.maximum_scratch_bytes + physical_plan.maximum_scratch_bytes
    );
    assert_eq!(io.workspaces_created, 1);
    assert_eq!(io.workspaces_removed, 1);
    assert_eq!(io.workspace_parent_syncs_completed, 1);
    assert_eq!(io.owner_markers_installed, 1);
    assert!(io.runs_created > 1);
    assert_eq!(io.runs_created, io.runs_verified);
    assert_eq!(io.runs_removed + 1, io.runs_created);
    assert!(io.data_read_bytes > io.data_write_bytes);
    assert!(io.data_write_calls >= io.runs_created);
    assert!(io.codec.probe_calls > 0);
    assert!(io.codec.raw_blocks + io.codec.compressed_blocks > 0);
    assert!(io.codec.raw_decode_blocks + io.codec.compressed_decode_blocks > 0);
    assert!(io.codec.encoded_bytes <= io.codec.decoded_bytes);
    assert_eq!(io.file_sync_calls, io.runs_created + 1);
    assert!(
        io.peak_live_run_files <= event_plan.maximum_live_files + physical_plan.maximum_live_files
    );
    assert!(io.peak_live_run_bytes <= migration.pipeline_scratch_upper_bytes);
    assert!(metrics.resource_governor.device_io.capacity.admissions >= 2);
    assert!(
        fs::read_dir(target.path().join("projection-scratch"))
            .unwrap()
            .next()
            .is_none()
    );
    drop(db);

    let reopened = Database::open(config).unwrap();
    assert!(!needs_migration(&reopened.storage, 2).unwrap());
    assert_eq!(
        reopened.metrics().unwrap().projection_migration_execution,
        ProjectionMigrationStats::default()
    );
}

#[test]
fn valid_crc_coverage_with_the_wrong_source_digest_fails_recovery_closed() {
    let source = tempfile::tempdir().unwrap();
    let source_db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    source_db
        .upsert_resource("tenant", "write", &request("r", None, "urn:value"))
        .unwrap();
    drop(source_db);
    let (_, mut records) = Wal::open(source.path()).unwrap();
    let record = records.remove(0);

    let target = tempfile::tempdir().unwrap();
    drop(Database::open(DatabaseConfig::new(target.path())).unwrap());
    let (mut wal, _) = Wal::open(target.path()).unwrap();
    wal.append(&record).unwrap();
    drop(wal);
    let storage = LocalStorage::open(target.path()).unwrap();
    let authority = AuthorityRepository::capture_authority(&storage, 0, 0).unwrap();
    let mut batch = storage_record_batch(&record, true, authority.as_ref()).unwrap();
    let marker = batch
        .mutations
        .iter_mut()
        .find(|mutation| mutation.resource_id == coverage_v2_key(1))
        .unwrap();
    let mut coverage = decode_coverage_v2(&marker.payload).unwrap();
    let mut independently_computed = ProjectionSourceDigest::empty();
    independently_computed.append_record(&record).unwrap();
    assert_eq!(coverage.source_digest, independently_computed.digest());
    coverage.source_digest[0] ^= 0x80;
    marker.payload = encode_coverage_v2(coverage).unwrap();
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    storage.flush_delta().unwrap();
    let stored = storage
        .snapshot(CommitSeq(1))
        .unwrap()
        .get_row(&coverage_v2_key(1))
        .unwrap()
        .unwrap();
    assert_eq!(
        decode_coverage_v2(&stored.payload).unwrap().source_digest,
        coverage.source_digest
    );
    drop(storage);

    let error = Database::open(DatabaseConfig::new(target.path())).unwrap_err();
    assert!(matches!(error, Error::Corruption { .. }), "{error:?}");
}

#[test]
fn migration_rejects_existing_conflicts_without_overwriting_manifest() {
    let source = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    populate(&db);
    drop(db);
    let target = tempfile::tempdir().unwrap();
    legacy_copy(source.path(), target.path(), 5, true);
    let original = fs::read(target.path().join("base/MANIFEST.json")).unwrap();
    assert!(matches!(
        Database::open(DatabaseConfig::new(target.path())),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(
        fs::read(target.path().join("base/MANIFEST.json")).unwrap(),
        original
    );
}

#[test]
fn migration_interrupted_before_atomic_install_remains_incomplete_after_tail_flush() {
    let source = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    let claim = populate(&db);
    drop(db);
    let target = tempfile::tempdir().unwrap();
    legacy_copy(source.path(), target.path(), 2, false);
    let storage = LocalStorage::open(target.path()).unwrap();
    assert!(needs_migration(&storage, 2).unwrap());
    let mut state = replay_state(target.path());
    for record in load_checkpoint_records(&storage, 2).unwrap() {
        apply_durable_record(&mut state, record).unwrap();
    }
    let (_, records) = Wal::open(target.path()).unwrap();
    for record in records
        .into_iter()
        .filter(|r| (3..=4).contains(&r.commit_seq()))
    {
        publish_storage_record(&storage, &record, false, false).unwrap();
        apply_durable_record(&mut state, record).unwrap();
        storage.flush_delta().unwrap();
    }
    assert!(
        needs_migration(&storage, 4).unwrap(),
        "tail flush must not certify missing old object history"
    );
    // Simulate a crash after durable tail publication but before migration.
    drop(storage);
    drop(state);
    let db = Database::open(DatabaseConfig::new(target.path())).unwrap();
    assert_history(&db, &claim);
    assert!(!needs_migration(&db.storage, 5).unwrap());
}

#[test]
fn object_keys_bind_domain_tenant_and_length_delimited_identity() {
    let ids = [
        object_key::<ResourceObject>("a", "bc"),
        object_key::<ResourceObject>("ab", "c"),
        object_key::<ResourceObject>("a", "b:c"),
        object_key::<ResourceObject>("a:b", "c"),
        object_key::<ResourceObject>("租户", "system:wal-record:1"),
        object_key::<Claim>("a", "bc"),
    ];
    let keys: BTreeSet<_> = ids.iter().collect();
    assert_eq!(keys.len(), ids.len());
    assert_eq!(
        object_key::<ResourceObject>("a", "bc"),
        object_key::<ResourceObject>("a", "bc")
    );
    assert!(
        object_key::<ResourceObject>(&"长".repeat(2000), &"id".repeat(4096))
            .as_str()
            .len()
            < 128
    );
}

#[test]
fn epoch2_coverage_is_per_head_and_legacy_global_marker_is_not_proof() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    populate(&db);
    let rows = db
        .storage
        .snapshot(CommitSeq(5))
        .unwrap()
        .scan_type("cognivium.object.coverage.v2")
        .unwrap();
    assert_eq!(rows.len(), 5);
    for seq in 1..=5 {
        assert!(rows.iter().any(|(key, _)| *key == coverage_v2_key(seq)));
    }
    let legacy = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(legacy.path()).unwrap();
    let mut marker = coverage_mutation(1).unwrap();
    marker.resource_id = ResourceId::parse("system:object-projection:1:coverage").unwrap();
    let prepared = storage
        .prepare(&MutationBatch {
            mutations: vec![marker],
        })
        .unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    assert!(needs_migration(&storage, 1).unwrap());
}

#[test]
fn previous_global_coverage_layout_migrates_without_conflicting_with_existing_objects() {
    let source = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    let claim = populate(&db);
    drop(db);
    let target = tempfile::tempdir().unwrap();
    drop(Database::open(DatabaseConfig::new(target.path())).unwrap());
    let (_, records) = Wal::open(source.path()).unwrap();
    let (mut wal, _) = Wal::open(target.path()).unwrap();
    let storage = LocalStorage::open(target.path()).unwrap();
    let mut state = replay_state(target.path());
    for record in records {
        wal.append(&record).unwrap();
        let seq = record.commit_seq();
        let authority = AuthorityRepository::capture_authority(&storage, seq - 1, seq - 1).unwrap();
        let mut batch = storage_record_batch(&record, false, authority.as_ref()).unwrap();
        let mut marker = coverage_mutation(seq).unwrap();
        marker.resource_id = ResourceId::parse("system:object-projection:1:coverage").unwrap();
        batch.mutations.push(marker);
        let prepared = storage.prepare(&batch).unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(seq),
                    durable_lsn: seq,
                },
            )
            .unwrap();
        apply_durable_record(&mut state, record).unwrap();
    }
    storage.checkpoint(CommitSeq(5)).unwrap();
    drop(storage);
    drop(wal);
    let db = Database::open(DatabaseConfig::new(target.path())).unwrap();
    assert_history(&db, &claim);
    assert!(!needs_migration(&db.storage, 5).unwrap());
}

#[test]
fn lag_and_corrupt_object_headers_fail_closed_without_memory_fallback() {
    for fault in 0..5 {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.upsert_resource("t", "key", &request("r", None, "urn:r"))
            .unwrap();
        db.state.write().unwrap().commit_seq = 2;
        assert!(matches!(
            db.resource("t", "r", None),
            Err(Error::Conflict(_))
        ));
        let object = db.state.read().unwrap().resource.resources["r"].clone();
        let mut mutation = object_mutation(&object).unwrap();
        match fault {
            0 => {} // physical commit 2 disagrees with object.system_from 1
            1 => mutation.payload = b"not json".to_vec(),
            2 => mutation.type_url = "wrong-domain".into(),
            3 => mutation.schema_version = 9,
            4 => {
                let mut wrong = object;
                wrong.tenant_id = "other".into();
                wrong.system_from = 2;
                mutation.payload = object_mutation(&wrong).unwrap().payload;
            }
            _ => unreachable!(),
        }
        let prepared = db
            .storage
            .prepare(&MutationBatch {
                mutations: vec![mutation],
            })
            .unwrap();
        db.storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(2),
                    durable_lsn: 2,
                },
            )
            .unwrap();
        assert!(matches!(
            db.resource("t", "r", None),
            Err(Error::Corruption { .. })
        ));
    }
}

#[test]
fn bounded_logical_order_search_and_snapshot_pins_do_not_depend_on_state_payloads() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for n in (0..20).rev() {
        db.upsert_resource(
            "t",
            &format!("k{n}"),
            &request(&format!("r{n:02}"), None, "urn:match"),
        )
        .unwrap();
    }
    let captured = AuthorityRepository::capture_authority(&db.storage, 20, 20).unwrap();
    db.upsert_resource("t", "update", &request("r00", Some(1), "urn:changed"))
        .unwrap();
    db.storage.checkpoint(CommitSeq(21)).unwrap();
    db.storage.reclaim_storage().unwrap();
    assert_eq!(captured.resource("t", "r00").unwrap().system_to, None);
    {
        let mut state = db.state.write().unwrap();
        state.resource.resources.clear();
        state.resource.resource_versions.clear();
    }
    for snapshot in [None, Some(20)] {
        let request: ResourceSearchRequest = serde_json::from_value(serde_json::json!({
            "filter":{"operator":"exact","field":"kind","value":"resource"},"limit":3,"snapshot_seq":snapshot
        })).unwrap();
        let results = db.search_resources("t", &request).unwrap();
        assert_eq!(
            results.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            vec!["r00", "r01", "r02"]
        );
        assert_eq!(results[0].system_to, snapshot.map(|_| 21));
    }
}

#[derive(Default)]
struct EmptyAuthorityRepository {
    capture: Mutex<Option<(u64, u64)>>,
}

struct EmptyAuthoritySnapshot;

#[test]
fn retention_governed_authority_defaults_refuse_without_spending_work() {
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let options = cognivium_storage_api::TypeScanOptions {
        deadline: Deadline::unbounded(),
        work: cognivium_common::SharedResourceBudget::new(
            ResourceBudget::new(10, 0, Deadline::unbounded()),
            &memory,
        )
        .unwrap(),
    };
    let snapshot = EmptyAuthoritySnapshot;
    assert!(matches!(
        snapshot.visit_current_resources_with_budget(&options, &mut |_| panic!("no fallback")),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        snapshot.visit_current_evidence_with_budget(&options, &mut |_| panic!("no fallback")),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        snapshot.visit_current_claims_with_budget(&options, &mut |_| panic!("no fallback")),
        Err(Error::Conflict(_))
    ));
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 10);
    drop(options);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn retention_source_work_exhaustion_is_not_authority_corruption() {
    let error = super::read::authority_read_error(cognivium_common::StableError::new(
        "BUDGET_EXCEEDED",
        "source scan",
    ));
    assert!(matches!(error, Error::Backpressure { code, .. } if code == "BUDGET_EXCEEDED"));
    let error = super::read::authority_read_error(cognivium_common::StableError::new(
        "SCAN_BUDGET_CONTRACT",
        "deadline",
    ));
    assert!(matches!(error, Error::Conflict(_)));
}

#[test]
fn retrieval_authority_rejects_an_expired_deadline_before_visiting_claims() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("t", "retrieval-deadline", observation()).unwrap();
    let snapshot = AuthorityRepository::capture_authority(&db.storage, 1, 1).unwrap();
    let memory = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let options = cognivium_storage_api::TypeScanOptions {
        deadline: Deadline::after(Duration::ZERO),
        work: cognivium_common::SharedResourceBudget::new(
            ResourceBudget::new(1_000, 1024 * 1024, Deadline::unbounded()),
            &memory,
        )
        .unwrap(),
    };
    let mut visited = 0;
    assert!(matches!(
        snapshot.visit_retrieval_claims("t", 1, &options, &memory, &mut |_, _| {
            visited += 1;
            Ok(true)
        },),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(visited, 0);
    drop(options);
    assert_eq!(memory.usage().used, 0);
}

impl AuthorityRepository for EmptyAuthorityRepository {
    fn capture_authority(
        &self,
        durable_head: u64,
        requested: u64,
    ) -> Result<Box<dyn AuthorityReadSnapshot>> {
        *self.capture.lock().unwrap() = Some((durable_head, requested));
        Ok(Box::new(EmptyAuthoritySnapshot))
    }
}

impl AuthorityReadSnapshot for EmptyAuthoritySnapshot {
    fn projection_source(&self) -> Result<ProjectionSourceDigest> {
        Ok(ProjectionSourceDigest::empty())
    }

    fn visit_current_resources(
        &self,
        _deadline: Deadline,
        _visitor: &mut AuthorityResourceVisitor<'_>,
    ) -> Result<()> {
        Ok(())
    }

    fn visit_current_claims(
        &self,
        _deadline: Deadline,
        _visitor: &mut AuthorityClaimVisitor<'_>,
    ) -> Result<()> {
        Ok(())
    }

    fn observation(&self, _tenant: &str, _id: &str) -> Result<Observation> {
        Err(Error::NotFound)
    }

    fn evidence(&self, _tenant: &str, _id: &str) -> Result<Evidence> {
        Err(Error::NotFound)
    }

    fn claim(&self, _tenant: &str, _id: &str) -> Result<Claim> {
        Err(Error::NotFound)
    }

    fn resource(&self, _tenant: &str, _id: &str) -> Result<ResourceObject> {
        Err(Error::NotFound)
    }

    fn resource_version(&self, _tenant: &str, _id: &str) -> Result<ResourceObject> {
        Err(Error::NotFound)
    }

    fn resources(
        &self,
        _tenant: &str,
        _limit: usize,
        _keep: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> Result<Vec<ResourceObject>> {
        Ok(Vec::new())
    }

    fn claims(
        &self,
        _tenant: &str,
        _valid_time: TimestampMillis,
        _limit: usize,
    ) -> Result<Vec<Claim>> {
        Ok(Vec::new())
    }
}

#[test]
fn old_authority_provider_rejects_owned_review_directory_without_emulation() {
    let memory = SharedMemoryBudget::new(16384);
    let work = cognivium_common::SharedResourceBudget::new(
        ResourceBudget::new(10, 1000, Deadline::after(Duration::from_secs(30))),
        &memory,
    )
    .unwrap();
    let request = ReviewDirectoryRequest {
        tenant: "tenant",
        status: ObservationStatus::ReviewRequired,
        first_created_at: i64::MIN,
        last_created_at: i64::MAX,
        after: None,
        max_rows: 1,
        max_scanned_ids: 1,
        max_materialized_bytes: 4096,
        max_row_payload_bytes: 1024,
        work: &work,
        memory: &memory,
        observer: None,
    };
    assert!(
        matches!(EmptyAuthoritySnapshot.open_review_directory(&request),Err(Error::Conflict(message)) if message=="authority provider lacks owned review directory cursors")
    );
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 10);
}

#[test]
fn authority_repository_and_snapshot_are_object_safe_provider_ports() {
    let implementation = EmptyAuthorityRepository::default();
    let repository: &dyn AuthorityRepository = &implementation;
    let snapshot = repository.capture_authority(17, 11).unwrap();
    assert_eq!(*implementation.capture.lock().unwrap(), Some((17, 11)));
    assert!(matches!(
        snapshot.observation("tenant", "missing"),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        snapshot.claim("tenant", "missing"),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        snapshot.evidence("tenant", "missing"),
        Err(Error::NotFound)
    ));
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(1));
    let options = cognivium_storage_api::TypeScanOptions {
        deadline,
        work: cognivium_common::SharedResourceBudget::new(
            ResourceBudget::new(16, 1024 * 1024, deadline),
            &memory,
        )
        .unwrap(),
    };
    assert!(matches!(snapshot.visit_evidence_batch_bounded("tenant",
        &["missing".into(), "missing".into()], 4096, &options, &memory,
        &mut |_, _| panic!("unsupported provider must not emulate an unbounded read")),
        Err(Error::Conflict(message)) if message=="authority provider lacks bounded Evidence batches"));
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 16);
    assert!(matches!(
        snapshot.resource("tenant", "missing"),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        snapshot.resource_version("tenant", "missing"),
        Err(Error::NotFound)
    ));
    assert!(
        snapshot
            .resources("tenant", 3, &mut |_| true)
            .unwrap()
            .is_empty()
    );
    assert!(snapshot.claims("tenant", 0, 3).unwrap().is_empty());
}

#[test]
fn local_authority_adapter_accepts_stateful_filters_and_enforces_result_limit() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for n in 0..5 {
        db.upsert_resource(
            "t",
            &format!("key-{n}"),
            &request(&format!("r{n}"), None, "urn:match"),
        )
        .unwrap();
    }
    let snapshot = AuthorityRepository::capture_authority(&db.storage, 5, 5).unwrap();
    let mut inspected = 0;
    let objects = snapshot
        .resources("t", 2, &mut |object| {
            inspected += 1;
            object.id != "r0"
        })
        .unwrap();
    assert_eq!(inspected, 5);
    assert_eq!(
        objects
            .iter()
            .map(|object| object.id.as_str())
            .collect::<Vec<_>>(),
        vec!["r1", "r2"]
    );
}

#[test]
fn online_knowledge_projection_preserves_observation_history_and_evidence_identity() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let mut input = observation();
    input.confidence = 0.1;
    let staged = db.ingest("t", "stage", input).unwrap();
    assert_eq!(staged.status, ObservationStatus::ReviewRequired);
    db.state.write().unwrap().knowledge.observations.clear();
    let promoted = db
        .promote(
            "t",
            &staged.external_observation_id,
            "promote",
            &PromotionRequest {
                expected_commit_seq: staged.commit_seq,
                reviewer: "reviewer".into(),
                reason: "manual review".into(),
            },
        )
        .unwrap();
    assert_eq!(promoted.status, ObservationStatus::Committed);

    let before = AuthorityRepository::capture_authority(&db.storage, 2, 1).unwrap();
    let staged_object = before
        .observation("t", &staged.external_observation_id)
        .unwrap();
    assert_eq!(staged_object.status, ObservationStatus::ReviewRequired);
    assert_eq!(staged_object.commit_seq, 1);
    let current = AuthorityRepository::capture_authority(&db.storage, 2, 2).unwrap();
    let promoted_object = current
        .observation("t", &staged.external_observation_id)
        .unwrap();
    assert_eq!(promoted_object.status, ObservationStatus::Committed);
    assert_eq!(promoted_object.commit_seq, 2);
    let claim = current.claims("t", 1, 1).unwrap().pop().unwrap();
    let evidence_key = object_key::<Evidence>("t", &claim.evidence_ids[0]);
    assert!(
        db.storage
            .snapshot(CommitSeq(1))
            .unwrap()
            .get_row(&evidence_key)
            .unwrap()
            .is_none()
    );
    let stored = db
        .storage
        .snapshot(CommitSeq(2))
        .unwrap()
        .get_row(&evidence_key)
        .unwrap()
        .unwrap();
    assert_eq!(stored.type_url, Evidence::TYPE_URL);
    let stored: StoredObject<Evidence> = serde_json::from_slice(&stored.payload).unwrap();
    assert_eq!(stored.object.id, claim.evidence_ids[0]);
    assert_eq!(stored.object.tenant_id, "t");
    assert_eq!(stored.object.commit_seq, 2);
    assert_eq!(stored.object.artifact_uri, "urn:test");
    assert_eq!(
        current.evidence("t", &claim.evidence_ids[0]).unwrap().id,
        claim.evidence_ids[0]
    );
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(1));
    let options = cognivium_storage_api::TypeScanOptions {
        deadline,
        work: cognivium_common::SharedResourceBudget::new(
            ResourceBudget::new(27, 1024 * 1024, deadline),
            &memory,
        )
        .unwrap(),
    };
    let mut batch = Vec::new();
    current
        .visit_evidence_batch_bounded(
            "t",
            &[
                claim.evidence_ids[0].clone(),
                "missing".into(),
                claim.evidence_ids[0].clone(),
            ],
            4096,
            &options,
            &memory,
            &mut |slot, value| {
                assert_eq!(slot, batch.len());
                batch.push(value.map(|value| value.id.clone()));
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(batch[0].as_deref(), Some(claim.evidence_ids[0].as_str()));
    assert!(batch[1].is_none());
    assert_eq!(batch[2].as_deref(), Some(claim.evidence_ids[0].as_str()));
    let mut foreign_slots = 0;
    current
        .visit_evidence_batch_bounded(
            "other",
            &[claim.evidence_ids[0].clone()],
            4096,
            &options,
            &memory,
            &mut |_, value| {
                assert!(value.is_none());
                foreign_slots += 1;
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(foreign_slots, 1);
    assert_eq!(options.work.snapshot().unwrap().remaining_candidates, 23);
    assert!(matches!(
        current.visit_evidence_batch_bounded(
            "t",
            &vec!["x".into(); 257],
            4096,
            &options,
            &memory,
            &mut |_, _| panic!("oversized batch must not read")
        ),
        Err(Error::InvalidInput(_))
    ));
}

#[test]
fn projection_preflight_rejects_oversized_batch_before_durable_commit() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.storage.max_batch_rows = 2;
    let db = Database::open(config.clone()).unwrap();
    // record + object + coverage needs three rows, and must not become a
    // permanently un-replayable WAL transaction under this configuration.
    assert!(
        db.upsert_resource("t", "key", &request("r", None, "urn:r"))
            .is_err()
    );
    assert_eq!(db.state.read().unwrap().commit_seq, 0);
    assert_eq!(db.storage.head().unwrap().0, 0);
    drop(db);
    assert_eq!(
        Database::open(config)
            .unwrap()
            .state
            .read()
            .unwrap()
            .commit_seq,
        0
    );
}

#[test]
fn coverage_and_closure_corruption_cannot_be_treated_as_missing_history() {
    for fault in 0..5 {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open(directory.path()).unwrap();
        let payload = serde_json::to_vec(&Coverage {
            version: if fault == 0 { 2 } else { 1 },
            head: if fault == 1 {
                9
            } else if fault == 2 {
                0
            } else if fault == 4 {
                1
            } else {
                2
            },
        })
        .unwrap();
        let mutation = put(
            coverage_key(if fault == 4 { 2 } else { 1 }),
            "cognivium.object.coverage.v1",
            payload,
        );
        let prepared = storage
            .prepare(&MutationBatch {
                mutations: vec![mutation],
            })
            .unwrap();
        storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(1),
                    durable_lsn: 1,
                },
            )
            .unwrap();
        if fault == 4 {
            let prepared = storage.prepare(&MutationBatch::default()).unwrap();
            storage
                .publish(
                    prepared,
                    CommitReceipt {
                        commit_seq: CommitSeq(2),
                        durable_lsn: 2,
                    },
                )
                .unwrap();
        }
        assert!(needs_migration(&storage, if fault == 4 { 2 } else { 1 }).is_err());
    }
    for fault in 0..4 {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.upsert_resource("t", "key", &request("r", None, "urn:r"))
            .unwrap();
        let object = db.state.read().unwrap().resource.resources["r"].clone();
        let mut closure = closure_mutation(&object, 2).unwrap();
        match fault {
            0 => closure.type_url = "wrong".into(),
            1 => closure.schema_version = 9,
            2 => closure.payload = b"invalid".to_vec(),
            3 => {
                let mut value: Closure = serde_json::from_slice(&closure.payload).unwrap();
                value.tenant = "other".into();
                closure.payload = serde_json::to_vec(&value).unwrap();
            }
            _ => unreachable!(),
        }
        let prepared = db
            .storage
            .prepare(&MutationBatch {
                mutations: vec![closure],
            })
            .unwrap();
        db.storage
            .publish(
                prepared,
                CommitReceipt {
                    commit_seq: CommitSeq(2),
                    durable_lsn: 2,
                },
            )
            .unwrap();
        db.state.write().unwrap().commit_seq = 2;
        assert!(matches!(
            db.resource("t", "r", Some(1)),
            Err(Error::Corruption { .. })
        ));
    }
}
