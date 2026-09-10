use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use cognivium_resource_governor::{DeviceIdentity, DeviceIoRegistry, IoClass};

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
    let checkpoint = db.metrics().unwrap().resource_governor;
    assert!(checkpoint.device_io.classes[&IoClass::Maintenance].completed_total > 0);
    assert!(
        checkpoint.device_io.classes[&IoClass::Maintenance].completed_bytes_total
            > after_ingest.device_io.classes[&IoClass::Maintenance].completed_bytes_total
    );
    assert_eq!(checkpoint.device_io.inflight_operations, 0);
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

#[derive(Debug)]
struct FixedDevice;

impl DeviceIdentityResolver for FixedDevice {
    fn identify_directory(&self, _path: &Path) -> Result<DeviceIdentity> {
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
    fn identify_directory(&self, path: &Path) -> Result<DeviceIdentity> {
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
    for snapshot in [&source.io, &destination.io] {
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
    }
}
