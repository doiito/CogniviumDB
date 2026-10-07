use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cognivium_resource_governor::{
    DeviceIdentity, DeviceIoOperationLimits, DeviceIoRegistry, IoClass,
    OPERATION_OBSERVER_MEMORY_BYTES,
};

use crate::device_io::{DatabaseRuntime, DeviceIdentityResolver};

use super::*;

fn input() -> ObservationInput {
    ObservationInput {
        subject: "entity:governed-a".into(),
        predicate: "knows".into(),
        object: TypedValue::Resource("entity:governed-b".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.95,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:governed".into(),
            content_hash: "sha256:governed".into(),
            locator: "line:1".into(),
            trust: 0.9,
        },
        text: "设备资源治理验证".into(),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}

#[test]
fn readonly_engine_accepts_parent_memory_and_request_local_device_observer() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let writable = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    writable
        .ingest("tenant", "operation-observer", input())
        .unwrap();
    drop(writable);

    let mut config = DatabaseConfig::new(directory.path());
    config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let parent_memory = cognivium_common::SharedMemoryBudget::new(
        config.resources.retained_memory_hard_bytes + OPERATION_OBSERVER_MEMORY_BYTES,
    );
    let runtime = DatabaseRuntime::default();
    let (database, observer) = Database::open_read_only_observed(
        config.clone(),
        runtime.clone(),
        &parent_memory,
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 128 * 1024 * 1024,
            maximum_metadata_operations: 1_000_000,
        },
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(database.verify().unwrap().commit_seq, 1);
    let receipt = observer.receipt().unwrap();
    assert!(receipt.completed_data_bytes > 0);
    assert_eq!(receipt.completed_read_bytes, receipt.completed_data_bytes);
    assert_eq!(receipt.completed_write_bytes, 0);
    assert_eq!(receipt.completed_unclassified_bytes, 0);
    assert!(receipt.metadata_operations > 0);
    assert!(parent_memory.usage().peak > OPERATION_OBSERVER_MEMORY_BYTES);
    drop(database);
    assert_eq!(observer.seal().unwrap(), receipt);
    drop(observer);
    assert_eq!(parent_memory.usage().used, 0);

    let bounded = Database::open_read_only_observed(
        config.clone(),
        runtime,
        &parent_memory,
        DeviceIoOperationLimits {
            maximum_admitted_data_bytes: 1,
            maximum_metadata_operations: 1,
        },
        Deadline::after(Duration::from_secs(30)),
    );
    assert!(bounded.is_err());
    assert!(
        Database::open_read_only_observed(
            DatabaseConfig::new(directory.path()),
            DatabaseRuntime::default(),
            &parent_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .is_err()
    );
    assert_eq!(parent_memory.usage().used, 0);
}

#[test]
fn invalid_process_memory_fails_before_creating_the_database_directory() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("must-not-exist");
    let mut config = DatabaseConfig::new(&path);
    config.resources.retained_memory_hard_bytes = config.storage.memtable_retained_hard_bytes - 1;
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(_))
    ));
    assert!(!path.exists());
}

#[test]
fn invalid_query_result_memory_fails_before_creating_the_database_directory() {
    let parent = tempfile::tempdir().unwrap();
    for (name, hard_bytes) in [
        ("zero-query-result", 0),
        (
            "oversized-query-result",
            ResourceGovernorConfig::default().retained_memory_hard_bytes + 1,
        ),
    ] {
        let path = parent.path().join(name);
        let mut config = DatabaseConfig::new(&path);
        config.resources.query_result_memory_hard_bytes = hard_bytes;
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(_))
        ));
        assert!(!path.exists());
    }
}

#[test]
fn invalid_query_wire_memory_fails_before_creating_the_database_directory() {
    let parent = tempfile::tempdir().unwrap();
    for (name, hard_bytes) in [
        ("zero-query-wire", 0),
        (
            "oversized-query-wire",
            ResourceGovernorConfig::default().retained_memory_hard_bytes + 1,
        ),
    ] {
        let path = parent.path().join(name);
        let mut config = DatabaseConfig::new(&path);
        config.resources.query_wire_memory_hard_bytes = hard_bytes;
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(_))
        ));
        assert!(!path.exists());
    }
}

#[test]
fn invalid_memory_consolidation_memory_fails_before_creating_the_database_directory() {
    let parent = tempfile::tempdir().unwrap();
    for (name, hard_bytes) in [
        ("zero-memory-consolidation", 0),
        (
            "oversized-memory-consolidation",
            ResourceGovernorConfig::default().retained_memory_hard_bytes + 1,
        ),
    ] {
        let path = parent.path().join(name);
        let mut config = DatabaseConfig::new(&path);
        config.resources.memory_consolidation_memory_hard_bytes = hard_bytes;
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(_))
        ));
        assert!(!path.exists());
    }
}

#[test]
fn wal_recovery_child_must_fit_process_memory_before_directory_creation() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("wal-recovery-must-not-exist");
    let mut config = DatabaseConfig::new(&path);
    config.resources.retained_memory_hard_bytes = 512 * 1024 * 1024;
    config.resources.page_codec_session_hard_bytes = 128 * 1024 * 1024;
    config.resources.index_artifact_load_hard_bytes = 128 * 1024 * 1024;
    config.resources.index_provider_memory_hard_bytes = 128 * 1024 * 1024;
    config.resources.paged_vector_query_memory_hard_bytes = 128 * 1024 * 1024;
    config.resources.paged_fulltext_query_memory_hard_bytes = 128 * 1024 * 1024;
    config.storage.memtable_retained_hard_bytes = 128 * 1024 * 1024;
    config.wal.recovery_memory_hard_bytes = 768 * 1024 * 1024;
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(message)) if message.contains("memory pool hard limit")
    ));
    assert!(!path.exists());
}

#[test]
fn recovery_proof_child_must_fit_process_memory_before_directory_creation() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("recovery-proof-must-not-exist");
    let mut config = DatabaseConfig::new(&path);
    let required = recovery::RecoveryProofMemory::required_limit(&config.recovery).unwrap();
    config.resources.retained_memory_hard_bytes = required - 1;
    let smaller_child = 64 * 1024 * 1024;
    config.resources.query_result_memory_hard_bytes = smaller_child;
    config.resources.query_wire_memory_hard_bytes = smaller_child;
    config.resources.ordered_identity_memory_hard_bytes = smaller_child;
    config.resources.memory_consolidation_memory_hard_bytes = smaller_child;
    config.resources.page_codec_session_hard_bytes = smaller_child;
    config.resources.index_artifact_load_hard_bytes = smaller_child;
    config.resources.index_provider_memory_hard_bytes = smaller_child;
    config.resources.paged_vector_query_memory_hard_bytes = smaller_child;
    config.resources.paged_fulltext_query_memory_hard_bytes = smaller_child;
    config.storage.memtable_retained_hard_bytes = smaller_child;
    config.storage.metadata_scan_memory_hard_bytes = smaller_child;
    config.wal.recovery_memory_hard_bytes = smaller_child;
    let error = match Database::open(config) {
        Ok(_) => panic!("undersized recovery proof parent was accepted"),
        Err(error) => error,
    };
    assert!(
        matches!(&error, Error::InvalidInput(message) if message.contains("memory pool hard limit")),
        "unexpected error: {error:?}"
    );
    assert!(!path.exists());
}

#[test]
fn undersized_process_memory_for_columnar_work_fails_before_directory_creation() {
    let parent = tempfile::tempdir().unwrap();
    for (name, configure) in [
        (
            "row-cache",
            (|config: &mut DatabaseConfig| {
                config.storage.columnar.max_cached_row_group_bytes = 512 * 1024 * 1024;
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "filter-cache",
            (|config: &mut DatabaseConfig| {
                config.storage.columnar.max_filter_cache_bytes = 512 * 1024 * 1024;
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "source-buffer",
            (|config: &mut DatabaseConfig| {
                config.storage.columnar.max_row_group_bytes = 512 * 1024 * 1024;
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "writer",
            (|config: &mut DatabaseConfig| {
                config.storage.columnar.max_decoded_row_group_bytes = 64 * 1024 * 1024;
            }) as fn(&mut DatabaseConfig),
        ),
    ] {
        let path = parent.path().join(name);
        let mut config = DatabaseConfig::new(&path);
        config.resources.retained_memory_hard_bytes = 256 * 1024 * 1024;
        config.resources.page_codec_session_hard_bytes = 128 * 1024 * 1024;
        config.resources.index_artifact_load_hard_bytes = 128 * 1024 * 1024;
        config.resources.index_provider_memory_hard_bytes = 128 * 1024 * 1024;
        config.resources.memory_consolidation_memory_hard_bytes = 128 * 1024 * 1024;
        config.storage.memtable_retained_hard_bytes = 128 * 1024 * 1024;
        config.storage.columnar.max_payload_bytes = 1024 * 1024;
        config.storage.columnar.max_decoded_row_group_bytes = 2 * 1024 * 1024;
        configure(&mut config);
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(message)) if message.contains("memory limit")
        ));
        assert!(!path.exists());
    }
}

#[test]
fn undersized_codec_memory_fails_before_creating_the_database_directory() {
    use cognivium_recovery_pack_local::PackCompression;
    use cognivium_storage_columnar::PayloadCompression;

    let parent = tempfile::tempdir().unwrap();
    for (name, configure) in [
        (
            "recovery",
            (|config: &mut DatabaseConfig| {
                config.recovery.pack.compression = PackCompression::AdaptiveZstdLevel1;
                config.recovery.pack.max_record_bytes = 128 * 1024;
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "columnar",
            (|config: &mut DatabaseConfig| {
                config.storage.columnar.payload_compression =
                    PayloadCompression::AdaptiveZstdLevel1;
            }) as fn(&mut DatabaseConfig),
        ),
    ] {
        let path = parent.path().join(name);
        let mut config = DatabaseConfig::new(&path);
        config.resources.page_codec_session_hard_bytes = 1024 * 1024;
        configure(&mut config);
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(message)) if message.contains("page codec requires")
        ));
        assert!(!path.exists());
    }
}

#[test]
fn unknown_compression_probe_fails_before_creating_the_database_directory() {
    use cognivium_page_codec::{CompressionProbeKey, FIRST_EXTENSION_PROBE_ID};
    use cognivium_recovery_pack_local::PackCompression;
    use cognivium_storage_columnar::PayloadCompression;

    let parent = tempfile::tempdir().unwrap();
    for (name, configure) in [
        (
            "recovery-probe",
            (|config: &mut DatabaseConfig| {
                config.recovery.pack.compression = PackCompression::AdaptiveLz4Fast;
                config.recovery.pack.compression_probe =
                    CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1);
            }) as fn(&mut DatabaseConfig),
        ),
        (
            "columnar-probe",
            (|config: &mut DatabaseConfig| {
                config.storage.columnar.payload_compression = PayloadCompression::AdaptiveLz4Fast;
                config.storage.columnar.payload_compression_probe =
                    CompressionProbeKey::new(FIRST_EXTENSION_PROBE_ID, 1);
            }) as fn(&mut DatabaseConfig),
        ),
    ] {
        let path = parent.path().join(name);
        let mut config = DatabaseConfig::new(&path);
        configure(&mut config);
        assert!(matches!(
            Database::open(config),
            Err(Error::InvalidInput(message)) if message.contains("compression probe")
        ));
        assert!(!path.exists());
    }
}

#[test]
fn bounded_lz4_sessions_fit_a_small_codec_budget_before_directory_creation() {
    use cognivium_recovery_pack_local::PackCompression;
    use cognivium_storage_columnar::PayloadCompression;

    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("lz4-bounded");
    let mut config = DatabaseConfig::new(&path);
    config.resources.page_codec_session_hard_bytes = 64 * 1024;
    config.storage.columnar.payload_compression = PayloadCompression::AdaptiveLz4Fast;
    config.recovery.pack.compression = PackCompression::AdaptiveLz4Fast;
    let database = Database::open(config).unwrap();
    assert!(path.exists());
    assert_eq!(
        database.metrics().unwrap().page_codec_memory.sessions.limit,
        64 * 1024
    );
}

#[test]
fn checkpoint_reopen_and_authority_reads_use_the_shared_device_governor() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.io.max_inflight_operations = 2;
    config.resources.io.max_inflight_bytes = 64 * 1024;
    config.resources.io.max_request_bytes = 32 * 1024;
    let db = Database::open(config.clone()).unwrap();
    let before_ingest = db.metrics().unwrap().resource_governor;
    db.ingest("tenant-governed", "write-1", input()).unwrap();
    let after_ingest = db.metrics().unwrap().resource_governor;
    assert!(
        after_ingest.device_io.classes[&IoClass::CommitRecovery].data_admitted_total
            > before_ingest.device_io.classes[&IoClass::CommitRecovery].data_admitted_total
    );
    assert!(
        after_ingest.device_io.classes[&IoClass::CommitRecovery].metadata_admitted_total
            > before_ingest.device_io.classes[&IoClass::CommitRecovery].metadata_admitted_total
    );
    db.checkpoint().unwrap();
    let checkpoint_metrics = db.metrics().unwrap();
    let checkpoint = &checkpoint_metrics.resource_governor;
    assert!(checkpoint.device_io.classes[&IoClass::Maintenance].completed_total > 0);
    assert!(
        checkpoint.device_io.classes[&IoClass::Maintenance].completed_bytes_total
            > after_ingest.device_io.classes[&IoClass::Maintenance].completed_bytes_total
    );
    assert_eq!(checkpoint.device_io.inflight_operations, 0);
    assert_eq!(checkpoint_metrics.storage_encode_buffered_memory.used, 0);
    assert_eq!(checkpoint_metrics.storage_encode_scratch_memory.used, 0);
    assert!(checkpoint_metrics.storage_encode_buffered_memory.peak > 0);
    assert!(checkpoint_metrics.storage_encode_scratch_memory.peak > 0);
    assert!(
        checkpoint.retained_memory.peak >= checkpoint_metrics.storage_encode_buffered_memory.peak
    );
    assert!(
        checkpoint.retained_memory.peak >= checkpoint_metrics.storage_encode_scratch_memory.peak
    );
    assert_eq!(
        checkpoint.retained_memory.limit,
        config.resources.retained_memory_hard_bytes
    );
    drop(db);

    let reopened = Database::open(config).unwrap();
    let opened = reopened.metrics().unwrap().resource_governor;
    assert!(opened.device_io.classes[&IoClass::CommitRecovery].completed_total > 0);
    let interactive_before = opened.device_io.classes[&IoClass::Interactive].completed_total;
    assert_eq!(
        reopened
            .current_claims("tenant-governed", 1, None, 10)
            .unwrap()
            .len(),
        1
    );
    let read = reopened.metrics().unwrap().resource_governor;
    assert!(read.device_io.classes[&IoClass::Interactive].completed_total > interactive_before);
    assert_eq!(read.device_io.inflight_operations, 0);
    assert_eq!(read.device_io.inflight_bytes, 0);

    let read_metrics = reopened.metrics().unwrap();
    assert!(read_metrics.storage_segment_deferred_opens > 0);
    assert!(read_metrics.storage_deferred_open_coalesced_groups > 0);
    assert_eq!(read_metrics.storage_deferred_open_legacy_groups, 0);
    assert!(read_metrics.storage_deferred_open_metadata_bytes > 0);
    assert!(read_metrics.storage_row_group_cache_resident_memory_peak_bytes > 0);
    assert_eq!(read_metrics.storage_source_buffer_memory.used, 0);
    assert!(read_metrics.storage_source_buffer_memory.peak > 0);
    assert_eq!(
        read_metrics.storage_source_buffer_memory.limit,
        read_metrics.resource_governor.retained_memory.limit
    );
    assert!(
        read_metrics.storage_row_group_cache_resident_memory_used_bytes
            <= read_metrics.storage_row_group_cache_resident_memory_limit_bytes
    );
    assert!(
        read_metrics.resource_governor.retained_memory.used
            >= read_metrics.storage_row_group_cache_resident_memory_used_bytes
                + read_metrics.storage_filter_cache.used_bytes
    );
    assert!(
        read_metrics.resource_governor.retained_memory.peak
            >= read_metrics.storage_row_group_cache_resident_memory_peak_bytes
    );
    assert!(
        read_metrics.resource_governor.retained_memory.peak
            >= read_metrics.storage_source_buffer_memory.peak
    );

    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("snapshot");
    let before_backup = reopened.metrics().unwrap().resource_governor;
    reopened.backup(&backup).unwrap();
    let bulk = reopened.metrics().unwrap().resource_governor;
    assert!(
        bulk.device_io.classes[&IoClass::Bulk].completed_bytes_total
            > before_backup.device_io.classes[&IoClass::Bulk].completed_bytes_total
    );
    assert_eq!(bulk.device_io.inflight_operations, 0);
    assert_eq!(bulk.device_io.inflight_bytes, 0);
}

#[test]
fn checkpoint_and_reopen_charge_page_codec_sessions_to_the_process_root() {
    use cognivium_recovery_pack_local::PackCompression;

    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.recovery.pack.compression = PackCompression::AdaptiveZstdLevel1;
    config.recovery.pack.max_record_bytes = 128 * 1024;
    config.resources.page_codec_session_hard_bytes = 16 * 1024 * 1024;

    let db = Database::open(config.clone()).unwrap();
    let root_budget = db.resource_governor.retained_memory().clone();
    let startup = db.metrics().unwrap();
    assert_eq!(startup.page_codec_memory.sessions.used, 0);
    assert!(startup.resource_governor.retained_memory.used > 0);
    db.ingest("tenant-codec-memory", "write-1", input())
        .unwrap();
    db.checkpoint().unwrap();
    let checkpoint = db.metrics().unwrap();
    assert_eq!(
        checkpoint.page_codec_memory.sessions.limit,
        config.resources.page_codec_session_hard_bytes
    );
    assert_eq!(checkpoint.page_codec_memory.sessions.used, 0);
    assert!(checkpoint.page_codec_memory.sessions.peak > 0);
    assert!(
        checkpoint.page_codec_memory.sessions.peak <= checkpoint.page_codec_memory.sessions.limit
    );
    assert!(checkpoint.page_codec_memory.reservations >= 2);
    assert_eq!(checkpoint.page_codec_memory.rejections, 0);
    assert_eq!(checkpoint.page_codec_memory.contract_failures, 0);
    assert!(
        checkpoint.resource_governor.retained_memory.peak
            >= checkpoint.page_codec_memory.sessions.peak
    );
    drop(db);

    assert_eq!(root_budget.usage().used, 0);

    let reopened = Database::open(config).unwrap();
    let reopened_budget = reopened.resource_governor.retained_memory().clone();
    let opened = reopened.metrics().unwrap();
    assert_eq!(opened.page_codec_memory.sessions.used, 0);
    assert!(opened.page_codec_memory.sessions.peak > 0);
    assert!(opened.page_codec_memory.reservations >= 2);
    assert_eq!(opened.page_codec_memory.rejections, 0);
    assert!(
        opened.resource_governor.retained_memory.peak >= opened.page_codec_memory.sessions.peak
    );
    assert_eq!(
        reopened
            .current_claims("tenant-codec-memory", 1, None, 10)
            .unwrap()
            .len(),
        1
    );
    drop(reopened);
    assert_eq!(reopened_budget.usage().used, 0);
}

#[derive(Debug)]
struct FixedDevice;

impl DeviceIdentityResolver for FixedDevice {
    fn identify_directory(
        &self,
        _path: &Path,
        _context: &crate::DeviceIdentityResolutionContext<'_>,
    ) -> Result<DeviceIdentity> {
        DeviceIdentity::parse("fixed-device").map_err(resource_error)
    }
}

#[test]
fn shared_runtime_combines_database_domains_and_rejects_policy_conflicts_pre_format() {
    let runtime = DatabaseRuntime::new(DeviceIoRegistry::new(2).unwrap(), Arc::new(FixedDevice));
    let parent = tempfile::tempdir().unwrap();
    let first_root = parent.path().join("first");
    let second_root = parent.path().join("second");
    let first =
        Database::open_with_runtime(DatabaseConfig::new(&first_root), runtime.clone()).unwrap();
    let second =
        Database::open_with_runtime(DatabaseConfig::new(&second_root), runtime.clone()).unwrap();
    assert_eq!(
        first
            .metrics()
            .unwrap()
            .device_io_registry
            .registered_devices,
        1
    );
    let before = second
        .metrics()
        .unwrap()
        .resource_governor
        .device_io
        .classes[&IoClass::CommitRecovery]
        .completed_bytes_total;
    first
        .ingest("tenant-shared", "shared-write", input())
        .unwrap();
    let after = second
        .metrics()
        .unwrap()
        .resource_governor
        .device_io
        .classes[&IoClass::CommitRecovery]
        .completed_bytes_total;
    assert!(after > before);

    let conflict_root = parent.path().join("conflict");
    let mut conflict = DatabaseConfig::new(&conflict_root);
    conflict.resources.io.max_queued_operations += 1;
    assert!(matches!(
        Database::open_with_runtime(conflict, runtime),
        Err(Error::InvalidInput(message)) if message.contains("DEVICE_IO_CONFIG_CONFLICT")
    ));
    assert!(!conflict_root.exists());
}

#[derive(Debug)]
struct SplitDevice {
    destination: std::path::PathBuf,
}

impl DeviceIdentityResolver for SplitDevice {
    fn identify_directory(
        &self,
        path: &Path,
        _context: &crate::DeviceIdentityResolutionContext<'_>,
    ) -> Result<DeviceIdentity> {
        let identity = if path.starts_with(&self.destination) {
            "destination-device"
        } else {
            "source-device"
        };
        DeviceIdentity::parse(identity).map_err(resource_error)
    }
}

#[test]
fn backup_uses_destination_domain_for_copy_and_validation() {
    let source_parent = tempfile::tempdir().unwrap();
    let destination = tempfile::tempdir().unwrap();
    let runtime = DatabaseRuntime::new(
        DeviceIoRegistry::new(2).unwrap(),
        Arc::new(SplitDevice {
            destination: destination.path().to_path_buf(),
        }),
    );
    let db = Database::open_with_runtime(
        DatabaseConfig::new(source_parent.path().join("database")),
        runtime,
    )
    .unwrap();
    db.ingest("tenant-split", "split-write", input()).unwrap();
    let before = db.metrics().unwrap();
    let source_capacity_before = before
        .device_io_registry
        .devices
        .iter()
        .find(|entry| entry.identity.as_str() == "source-device")
        .unwrap()
        .io
        .capacity;
    db.backup(&destination.path().join("snapshot")).unwrap();
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.device_io_registry.registered_devices, 2);
    let source = metrics
        .device_io_registry
        .devices
        .iter()
        .find(|entry| entry.identity.as_str() == "source-device")
        .unwrap();
    let destination = metrics
        .device_io_registry
        .devices
        .iter()
        .find(|entry| entry.identity.as_str() == "destination-device")
        .unwrap();
    assert!(source.io.classes[&IoClass::Bulk].completed_bytes_total > 0);
    assert!(destination.io.classes[&IoClass::Bulk].completed_bytes_total > 0);
    assert!(destination.io.classes[&IoClass::Bulk].metadata_admitted_total > 0);
    assert_eq!(source.io.capacity, source_capacity_before);
    assert_eq!(destination.io.capacity.admissions, 1);
    assert_eq!(destination.io.capacity.observations, 1);
    for snapshot in [&source.io, &destination.io] {
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }
}

#[test]
fn backup_capacity_rejection_is_pre_namespace_retryable_and_keeps_database_ready() {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path().join("database"));
    config.backup_capacity_emergency_reserve_bytes = 1;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-capacity", "capacity-write", input())
        .unwrap();
    let before = db.metrics().unwrap();
    let available = u64::MAX;
    let held_bytes = available - 1;
    let held = db
        .resource_governor
        .device_io()
        .reserve_capacity(available, held_bytes, 0)
        .unwrap();
    let output = root.path().join("snapshot");
    assert!(matches!(
        db.backup(&output),
        Err(Error::Backpressure { code, .. }) if code == "DEVICE_CAPACITY"
    ));
    assert!(!output.exists());
    assert!(db.is_ready());
    let rejected = db.metrics().unwrap();
    assert_eq!(rejected.commit_seq, before.commit_seq);
    assert_eq!(rejected.storage_head, before.storage_head);
    assert_eq!(rejected.wal.head, before.wal.head);
    assert_eq!(
        rejected.resource_governor.device_io.capacity.reserved_bytes,
        held_bytes
    );

    drop(held);
    let manifest = db.backup(&output).unwrap();
    assert_eq!(manifest.commit_seq, before.commit_seq);
    assert!(cognivium_backup_local::verify(&output, &Default::default()).is_ok());
    assert_eq!(
        db.metrics()
            .unwrap()
            .resource_governor
            .device_io
            .capacity
            .reserved_bytes,
        0
    );
}

#[test]
fn storage_checkpoint_capacity_rejection_is_retryable_and_keeps_database_ready() {
    let root = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(root.path().join("database"));
    config.storage.storage_capacity_emergency_reserve_bytes = 1;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-storage-capacity", "capacity-write", input())
        .unwrap();
    let before = db.metrics().unwrap();
    let held = db
        .resource_governor
        .device_io()
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();

    assert!(matches!(
        db.checkpoint(),
        Err(Error::Backpressure { code, .. }) if code == "DEVICE_CAPACITY"
    ));
    assert!(db.is_ready());
    let rejected = db.metrics().unwrap();
    assert_eq!(rejected.commit_seq, before.commit_seq);
    assert_eq!(rejected.storage_head, before.storage_head);
    assert_eq!(
        rejected.storage_base_watermark,
        before.storage_base_watermark
    );
    assert_eq!(rejected.wal.head, before.wal.head);
    assert_eq!(rejected.storage_output_capacity_rejections_total, 1);

    drop(held);
    let checkpoint = db.checkpoint().unwrap();
    assert_eq!(checkpoint.commit_seq, before.commit_seq);
    let completed = db.metrics().unwrap();
    assert!(completed.storage_output_capacity_manifest_admissions_total >= 1);
    assert!(completed.storage_output_capacity_file_admissions_total >= 1);
    assert_eq!(
        completed
            .resource_governor
            .device_io
            .capacity
            .reserved_bytes,
        0
    );
}

#[test]
fn recovery_pack_capacity_rejection_keeps_wal_anchor_and_retries() {
    const MIN_AVAILABLE_BYTES: u64 = 64 * 1024 * 1024;

    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let initial = cognivium_resource_governor::filesystem_capacity(root.path()).unwrap();
    assert!(initial.available_bytes > MIN_AVAILABLE_BYTES);
    let recovery_emergency = initial.available_bytes / 2;
    let storage_headroom = recovery_emergency / 2;
    let mut config = DatabaseConfig::new(root.path().join("database"));
    config.storage.storage_capacity_emergency_reserve_bytes = 1;
    test_config::bounded_storage_fixture(&mut config.storage);
    config.recovery.pack.capacity_emergency_reserve_bytes = recovery_emergency;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-recovery-capacity", "capacity-write", input())
        .unwrap();
    let before = db.metrics().unwrap();
    let filesystem = cognivium_resource_governor::filesystem_capacity(&db.config.data_dir).unwrap();
    assert!(filesystem.available_bytes > recovery_emergency);
    let held_bytes = filesystem.available_bytes - storage_headroom;
    let held = db
        .resource_governor
        .device_io()
        .reserve_capacity(filesystem.available_bytes, held_bytes, 0)
        .unwrap();

    assert!(matches!(
        db.checkpoint(),
        Err(Error::Backpressure { code, .. }) if code == "DEVICE_CAPACITY"
    ));
    let rejected = db.metrics().unwrap();
    assert!(db.is_ready());
    assert_eq!(rejected.commit_seq, before.commit_seq);
    assert_eq!(rejected.wal.head, before.wal.head);
    assert_eq!(rejected.wal.retention_anchor, before.wal.retention_anchor);
    assert_eq!(
        rejected.recovery_pack_namespace_capacity_admissions_total,
        0
    );
    assert_eq!(rejected.recovery_pack_growth_capacity_admissions_total, 0);
    assert_eq!(rejected.recovery_pack_capacity_rejections_total, 1);
    assert_eq!(
        rejected.resource_governor.device_io.capacity.reserved_bytes,
        held_bytes
    );

    drop(held);
    let checkpoint = db.checkpoint().unwrap();
    assert_eq!(checkpoint.commit_seq, before.commit_seq);
    let completed = db.metrics().unwrap();
    assert_eq!(
        completed.wal.retention_anchor.unwrap().commit_seq,
        before.commit_seq
    );
    assert_eq!(
        completed.recovery_pack_namespace_capacity_admissions_total,
        1
    );
    assert!(completed.recovery_pack_growth_capacity_admissions_total > 0);
    assert_eq!(completed.recovery_pack_inventory_scan_passes_total, 1);
    assert!(completed.recovery_pack_inventory_quanta_total >= 1);
    assert!(completed.recovery_pack_verified_opens_total >= 1);
    assert_eq!(completed.recovery_pack_reconcile_validation_passes_total, 1);
    assert_eq!(completed.recovery_pack_reconcile_mutation_passes_total, 1);
    assert_eq!(
        completed
            .resource_governor
            .device_io
            .capacity
            .reserved_bytes,
        0
    );
}

#[test]
fn pinned_index_generation_capacity_rejection_is_atomic_and_retryable() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = DatabaseConfig::new(root.path().join("database"));
    config.index_artifact_emergency_reserve_bytes = 1;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-capacity", "pinned-index-input", input())
        .unwrap();
    db.build_index_generation(
        "system",
        "pinned-index-build-2",
        &IndexBuildRequest {
            index_id: "claim-fulltext".into(),
            provider: "builtin.bm25".into(),
            config: serde_json::json!({}),
        },
    )
    .unwrap();
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "pinned-index-activate-2",
        &IndexActivationRequest {
            generation: 2,
            expected_active_generation: None,
        },
    )
    .unwrap();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let lease = db
        .retained_indexes
        .lock()
        .unwrap()
        .get(&(index_id, Generation(2)))
        .unwrap()
        .clone();
    lease.verify().unwrap();
    let before = db.metrics().unwrap();
    let catalog_before = db.index_generations("system", "claim-fulltext").unwrap();
    let held = db
        .resource_governor
        .device_io()
        .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
        .unwrap();
    let request = IndexBuildRequest {
        index_id: "claim-fulltext".into(),
        provider: "builtin.bm25".into(),
        config: serde_json::json!({"k1": 1.4}),
    };

    assert!(matches!(
        db.build_index_generation("system", "pinned-index-build-3", &request),
        Err(Error::Backpressure { code, .. }) if code == "DEVICE_CAPACITY"
    ));
    assert!(db.is_ready());
    lease.verify().unwrap();
    let rejected = db.metrics().unwrap();
    assert_eq!(rejected.commit_seq, before.commit_seq);
    assert_eq!(rejected.storage_head, before.storage_head);
    assert_eq!(rejected.wal.head, before.wal.head);
    let catalog_after = db.index_generations("system", "claim-fulltext").unwrap();
    assert_eq!(catalog_after.len(), catalog_before.len());
    assert_eq!(
        catalog_after
            .iter()
            .map(|record| (record.descriptor.generation, record.state))
            .collect::<Vec<_>>(),
        catalog_before
            .iter()
            .map(|record| (record.descriptor.generation, record.state))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        rejected.index_artifact_capacity_rejections_total,
        before.index_artifact_capacity_rejections_total + 1
    );
    assert!(
        std::fs::read_dir(root.path().join("database/index-artifacts/generations"))
            .unwrap()
            .all(|entry| !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".tmp-"))
    );

    drop(held);
    let built = db
        .build_index_generation("system", "pinned-index-build-3", &request)
        .unwrap();
    assert_eq!(built.version, 3);
    db.activate_index_generation(
        "system",
        "claim-fulltext",
        "pinned-index-activate-3",
        &IndexActivationRequest {
            generation: 3,
            expected_active_generation: Some(2),
        },
    )
    .unwrap();
    lease.verify().unwrap();
    let admitted = db.metrics().unwrap();
    assert_eq!(admitted.index_artifact_capacity_rejections_total, 1);
    assert_eq!(
        admitted.index_artifact_buffered_capacity_admissions_total
            + admitted.index_artifact_streaming_capacity_admissions_total
            + admitted.index_artifact_external_capacity_admissions_total,
        2
    );
    assert_eq!(
        admitted.resource_governor.device_io.capacity.reserved_bytes,
        0
    );
}

#[test]
fn zero_backup_capacity_reserve_rejects_before_database_directory_creation() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("database");
    let mut config = DatabaseConfig::new(&directory);
    config.backup_capacity_emergency_reserve_bytes = 0;
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(_))
    ));
    assert!(!directory.exists());
}

#[test]
fn zero_storage_capacity_reserve_rejects_before_database_directory_creation() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("database");
    let mut config = DatabaseConfig::new(&directory);
    config.storage.storage_capacity_emergency_reserve_bytes = 0;
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(_))
    ));
    assert!(!directory.exists());
}

#[test]
fn zero_recovery_pack_capacity_reserve_rejects_before_database_directory_creation() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("database");
    let mut config = DatabaseConfig::new(&directory);
    config.recovery.pack.capacity_emergency_reserve_bytes = 0;
    assert!(matches!(
        Database::open(config),
        Err(Error::InvalidInput(_))
    ));
    assert!(!directory.exists());
}
