use super::*;
use cognivium_common::{Result as StableResult, StableError};
use cognivium_storage_api::SnapshotBatchVisitor;

struct UnboundedOnly;
impl SnapshotReader for UnboundedOnly {
    fn get_row(&self, _: &ResourceId) -> StableResult<Option<SnapshotRow>> {
        panic!("unbounded fallback is forbidden");
    }
    fn scan_type_batches(
        &self,
        _: &str,
        _: usize,
        _: &mut SnapshotBatchVisitor<'_>,
    ) -> StableResult<()> {
        panic!("scan fallback is forbidden");
    }
}

#[test]
fn unsupported_provider_fails_closed_without_point_or_scan_fallback() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    db.upsert_resource(
        "tenant-a",
        "create",
        &resource_request("r", None, "resource"),
    )
    .unwrap();
    let mut snapshot = LocalAuthoritySnapshot::capture(&db.storage, 1, 1).unwrap();
    snapshot.objects = Box::new(UnboundedOnly);
    assert!(matches!(
        snapshot.object_identity("tenant-a", ObjectKind::Resource, "r", deadline()),
        Err(Error::Conflict(_))
    ));
}

struct LateProvider {
    inner: Box<dyn SnapshotReader>,
}
impl SnapshotReader for LateProvider {
    fn get_row(&self, _: &ResourceId) -> StableResult<Option<SnapshotRow>> {
        panic!("unbounded fallback");
    }
    fn scan_type_batches(
        &self,
        _: &str,
        _: usize,
        _: &mut SnapshotBatchVisitor<'_>,
    ) -> StableResult<()> {
        panic!("scan fallback");
    }
    fn get_row_with_payload_limit(
        &self,
        id: &ResourceId,
        max: usize,
        options: PointBatchOptions,
    ) -> StableResult<Option<SnapshotRow>> {
        let row = self.inner.get_row_with_payload_limit(id, max, options)?;
        if max == 68 {
            std::thread::sleep(Duration::from_millis(30));
        }
        Ok(row)
    }
}

#[test]
fn provider_returning_after_absolute_deadline_cannot_publish_identity() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    db.upsert_resource(
        "tenant-a",
        "create",
        &resource_request("r", None, "resource"),
    )
    .unwrap();
    let mut snapshot = LocalAuthoritySnapshot::capture(&db.storage, 1, 1).unwrap();
    snapshot.objects = Box::new(LateProvider {
        inner: snapshot.objects,
    });
    assert!(matches!(
        snapshot.object_identity(
            "tenant-a",
            ObjectKind::Resource,
            "r",
            Deadline::after(Duration::from_millis(15))
        ),
        Err(Error::DeadlineExceeded)
    ));
}

#[test]
fn actual_storage_rejects_excessive_points_and_invalid_or_different_source_coverage() {
    for fault in 0..8 {
        let root = tempfile::tempdir().unwrap();
        let mut config = LocalStorageConfig::default();
        test_config::bounded_storage_fixture(&mut config);
        let storage = LocalStorage::open_with_config(root.path(), config).unwrap();
        let source = [0x51; 32];
        let mut coverage = codec::coverage_mutation(1, source).unwrap();
        let mut value = codec::mutation(
            "tenant-a",
            "r",
            ObjectIdentity {
                kind: ObjectKind::Resource,
                version: 1,
                commit_seq: 1,
                deleted: false,
            },
        )
        .unwrap();
        match fault {
            0 => coverage.payload[20] ^= 0xff, // bad contract with valid CRC
            1 => coverage.payload[52] ^= 0xff, // source fork with valid CRC
            2 => coverage.type_url.push('x'),
            3 => coverage.schema_version = 2,
            4 => value.payload.resize(1024 * 1024, 0), // winning row must reject before owned copy
            5 => coverage.payload.resize(1024 * 1024, 0),
            6 => coverage.payload[84] ^= 0xff,
            7 => coverage.resource_id = ResourceId::parse("system:wrong-coverage").unwrap(),
            _ => unreachable!(),
        }
        if fault == 0 || fault == 1 {
            let crc = cognivium_common::checksum::hash(&coverage.payload[..84]);
            coverage.payload[84..88].copy_from_slice(&crc.to_le_bytes());
        }
        let batch = MutationBatch {
            mutations: vec![coverage_v2_mutation(1, source).unwrap(), coverage, value],
        };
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
        for persisted in [false, true] {
            if persisted {
                storage.checkpoint(CommitSeq(1)).unwrap();
            }
            let snapshot = LocalAuthoritySnapshot::capture(&storage, 1, 1).unwrap();
            assert!(
                snapshot
                    .object_identity("tenant-a", ObjectKind::Resource, "r", deadline())
                    .is_err(),
                "fault {fault}, persisted {persisted}"
            );
        }
    }
}

#[test]
fn broken_provider_cannot_escape_cap_by_returning_an_oversized_owned_row() {
    struct Broken;
    impl SnapshotReader for Broken {
        fn get_row(&self, _: &ResourceId) -> StableResult<Option<SnapshotRow>> {
            panic!("unbounded fallback");
        }
        fn scan_type_batches(
            &self,
            _: &str,
            _: usize,
            _: &mut SnapshotBatchVisitor<'_>,
        ) -> StableResult<()> {
            panic!("scan fallback");
        }
        fn get_row_with_payload_limit(
            &self,
            id: &ResourceId,
            max: usize,
            _: PointBatchOptions,
        ) -> StableResult<Option<SnapshotRow>> {
            if max != 88 {
                return Err(StableError::new("BROKEN_PROVIDER", "unexpected call"));
            }
            Ok(Some(SnapshotRow {
                resource_id: id.clone(),
                type_url: "cognivium.object.security_identity_coverage.v1".into(),
                schema_version: 1,
                commit_seq: CommitSeq(1),
                payload: vec![0; 89],
            }))
        }
    }
    assert!(codec::validate_snapshot_coverage(&Broken, 1, deadline()).is_err());
}
